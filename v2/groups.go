package chunkdb

import (
	"cmp"
	"context"
	"errors"
	"fmt"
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
	// ReadPreference defaults to [ReadLeader]. Follower reads can lag.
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
	// ReadAny accepts the first readable member, including a bootstrapped
	// read-only member on a server without election metadata.
	ReadAny ReadPreference = "any"
)

const maxGroupMembers = 64

func newGroupState(opts GroupOptions, resolved resolvedOptions) (*groupState, error) {
	if !resolved.tls || resolved.tlsInsecure || resolved.uri.User == "" {
		return nil, connectionErrorf("", nil, "managed group discovery requires verified TLS and a user login")
	}
	if opts.ID != "" && !validGroupID(opts.ID) {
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

type groupMember struct {
	id, address string
}

// Never copy credentials, a path or transport settings from a peer URI.
func groupEndpoint(id, uri string) (groupMember, error) {
	host, secure := strings.CutPrefix(uri, "chunks://")
	if secure && len(uri) <= 255 && isName(id) {
		addresses, err := normalizeAddresses([]string{strings.TrimSuffix(host, "/")})
		if err == nil {
			return groupMember{id, addresses[0]}, nil
		}
	}
	return groupMember{}, protocolErrorf(showGroup, "invalid group member or endpoint")
}

func groupRoster(info ReplicationGroup) ([]groupMember, error) {
	var members []groupMember
	listed := false
	if len(info.Voters) == 0 {
		return nil, protocolErrorf(showGroup, "empty voter roster")
	}
	for i, list := range [][]ReplicationVoter{info.Voters, info.IncomingVoters, info.Learners} {
		if len(list) > maxGroupMembers {
			return nil, protocolErrorf(showGroup, "too many group members")
		}
		var previous string
		for _, entry := range list {
			member, err := groupEndpoint(entry.MemberID, entry.Endpoint)
			if err != nil {
				return nil, err
			}
			if previous >= member.id {
				return nil, protocolErrorf(showGroup, "unordered or duplicate group member")
			}
			previous = member.id
			// A leader is always a committed or incoming voter.
			if member.id == info.MemberID && (info.Role != "leader" || i < 2) {
				listed = true
			}
			members = append(members, member)
		}
	}
	if !listed && info.Role != "removed" && info.Role != "fenced" {
		return nil, protocolErrorf(showGroup, "local member is missing from the committed roster")
	}
	return members, nil
}

// sameSession reports whether two replies describe the same member in the
// same role and term. Leader hints and fences can change within a term.
// Without a role only SHOW reports the persisted term.
func (g *ReplicationGroup) sameSession(other *ReplicationGroup) bool {
	return g != nil && other != nil && g.State == other.State && g.GroupID == other.GroupID && g.MemberID == other.MemberID &&
		g.Genesis == other.Genesis && g.RosterDigest == other.RosterDigest && g.Role == other.Role && (g.Role == "" || g.Term == other.Term)
}

// The client, pool leases and their dedicated connections share this identity
// and term floor. No network operation runs under mu.
type groupState struct {
	preference          ReadPreference
	mu                  sync.Mutex
	id, genesis, digest string
	known               []groupMember
	term, generation    uint64
	leader              string
	serving             bool
	conflicted          bool
	retryAt             time.Time
}

func (g *groupState) current(cn *conn) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	info := cn.info.ReplicationGroup
	return !g.conflicted && cn.groupGeneration == g.generation && info.Term == g.term &&
		(info.Role == "leader" || !g.serving || info.MemberID != g.leader)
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
	if (g.id != "" && g.id != info.GroupID) || (g.genesis != "" && (g.genesis != info.Genesis || g.digest != info.RosterDigest)) {
		return 0, connectionErrorf("CONNECT", nil, "replication group identity mismatch at %s", address)
	}
	for _, m := range g.known {
		if m.address == address && m.id != info.MemberID {
			return 0, connectionErrorf("CONNECT", nil, "replication member mismatch at %s", address)
		}
	}
	g.id, g.genesis, g.digest = info.GroupID, info.Genesis, info.RosterDigest
	if info.Term > g.term {
		g.term, g.leader, g.conflicted, g.serving = info.Term, "", false, false
		g.generation++
	}
	if info.Term == g.term && info.Role == "leader" {
		if g.leader != "" && g.leader != info.MemberID {
			g.conflicted = true
			return 0, connectionErrorf("CONNECT", nil, "conflicting leaders for group term %d", info.Term)
		}
		g.leader = info.MemberID
	}
	if info.Term == g.term && info.MemberID == g.leader {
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

// The bootstrap identities are immutable. Joint rosters can repeat a member
// across voters and incoming_voters. Validate the complete update first.
func (g *groupState) learn(members []groupMember, address, localID string) error {
	g.mu.Lock()
	defer g.mu.Unlock()
	known := slices.Clone(g.known)
	for _, m := range members {
		if m.address == address && m.id != localID {
			return protocolErrorf(showGroup, "roster disagrees with the authenticated member")
		}
		if slices.Contains(known, m) {
			continue
		}
		for _, previous := range known {
			if previous.address == m.address || previous.id == m.id {
				return protocolErrorf(showGroup, "conflicting group member identity")
			}
		}
		if len(known) == maxGroupMembers {
			return protocolErrorf(showGroup, "too many group members")
		}
		known = append(known, m)
	}
	g.known = known
	return nil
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
	if !cn.info.Supports("quorum_failover") || hello == nil || hello.State != "bootstrapped" {
		return connectionErrorf("CONNECT", nil, "expected a bootstrapped replication group member")
	}
	generation, err := g.observe(cn.address, *hello)
	if err != nil {
		return err
	}
	if err := checkLimits(cn.info, showGroup, showGroup, nil); err != nil {
		return err
	}
	reply, err := c.execOn(ctx, cn, showGroup, showGroup, nil)
	var members []groupMember
	switch {
	case errors.Is(err, ErrPermissionDenied):
		// Without MONITOR the authenticated hint can locate another
		// candidate. Its own HELLO must still prove identity and admission.
		if hello.LeaderEndpoint != "" {
			member, err := groupEndpoint(hello.LeaderID, hello.LeaderEndpoint)
			if err != nil {
				return err
			}
			members = []groupMember{member}
		}
	case err != nil:
		return err
	default:
		status, err := parseReplicationGroup(showGroup, reply)
		if err != nil {
			return err
		}
		if !status.sameSession(hello) || status.WritesFenced != hello.WritesFenced || status.ElectionsFenced != hello.ElectionsFenced {
			if status.MemberID == hello.MemberID && status.Term >= hello.Term {
				if _, err := g.observe(cn.address, status); err != nil {
					return err
				}
			}
			return connectionErrorf("CONNECT", nil, "group state changed after login at %s", cn.address)
		}
		members, err = groupRoster(status)
		if err != nil {
			return err
		}
	}
	if err := g.learn(members, cn.address, hello.MemberID); err != nil {
		return err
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
		if !g.WritesFenced && !g.ElectionsFenced && preference != ReadFollower {
			return 1
		}
	case "follower", "learner":
		if !g.ElectionsFenced && preference != ReadLeader {
			if preference == ReadPreferFollower {
				return 2
			}
			return 1
		}
	case "":
		if preference == ReadAny {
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
	for pass := 0; ; pass++ {
		var selected *conn
		var failures []error
		electing := false
		addresses := g.addresses(c.opts.addresses)
		for i := 0; i < len(addresses) && ctx.Err() == nil; i++ {
			address := addresses[i]
			cn, err := c.dialAddress(ctx, backup, address)
			if err == nil {
				err = c.probeGroup(ctx, cn)
				if err != nil {
					_ = cn.shutdown(err)
				}
			}
			if err != nil {
				failures = append(failures, fmt.Errorf("%s: %w", address, err))
				continue
			}
			addresses = g.addresses(c.opts.addresses)
			rank := cn.info.ReplicationGroup.rank(preference)
			electing = electing || !cn.info.ReplicationGroup.ElectionsFenced
			if rank > 0 && g.current(cn) && (selected == nil || !g.current(selected) ||
				selected.terminalError() != nil || rank > selected.info.ReplicationGroup.rank(preference)) {
				cn, selected = selected, cn
			}
			if cn != nil {
				_ = cn.shutdown(closedError("CONNECT"))
			}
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
		if pass+1 >= electionPasses || (pass+1 >= discoveryPasses && !electing) {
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

// Unknown statements and mixed transactions use the leader.
func groupRead(command string) bool {
	if command == "SHOW COMMIT" {
		// A follower can lag behind the commit being looked up.
		return false
	}
	verb, _, _ := strings.Cut(strings.TrimSuffix(command, ";"), " ")
	switch verb {
	case "GET", "SCAN", "AGGREGATE", "DESCRIBE", "SHOW", "PING":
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

// Only a pre-admission refusal can repeat a standalone operation. A lost
// response, a general write fence, and a transaction never take this path.
func (c *Client) followLeader(ctx context.Context, run func() (Reply, error)) (Reply, error) {
	reply, err := run()
	var server *Error
	if !errors.As(err, &server) || server.ServerCode != CodeInvalidArgument ||
		!groupRefusal(server.Metadata.Reason) || server.Metadata.Reason == "replication_fenced" {
		return reply, err
	}
	if applied, ok := server.ServerKeys["applied"]; ok && applied != "false" {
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
