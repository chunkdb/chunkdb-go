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

// ReplicationGroup is the local group state from HELLO. Role and Term describe
// the election, independently of table roles and the last committed log entry.
// LeaderID and LeaderEndpoint are hints and may be empty.
type ReplicationGroup struct {
	State, GroupID, MemberID, Genesis, RosterDigest string
	WritesFenced, ElectionsFenced                   bool
	Term                                            uint64
	Role, LeaderID, LeaderEndpoint                  string
}

const (
	showGroup       = "SHOW REPLICATION GROUP"
	maxGroupMembers = 64
)

func groupHex(value string, size int) bool {
	return len(value) == size && strings.Trim(value, "0123456789abcdef") == ""
}

func newGroupState(opts GroupOptions, resolved resolvedOptions) (*groupState, error) {
	if !resolved.tls || resolved.tlsInsecure || resolved.uri.User == "" {
		return nil, connectionErrorf("", nil, "managed group discovery requires verified TLS and a user login")
	}
	if opts.ID != "" && (!groupHex(opts.ID, 32) || strings.Trim(opts.ID, "0") == "") {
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

func parseGroupInfo(command string, reply Reply) (ReplicationGroup, error) {
	var g ReplicationGroup
	fields, err := replyFields(command, reply)
	if err != nil || len(fields) != len(reply.Map) {
		return g, protocolErrorf(command, "invalid replication group map")
	}
	g.State, err = fieldText(command, fields, "state")
	if err != nil || (g.State != "bootstrapped" && g.State != "bootstrap_required") {
		return g, protocolErrorf(command, "invalid replication group state")
	}
	if fields["writes_fenced"].Kind != ReplyBoolean || fields["elections_fenced"].Kind != ReplyBoolean {
		return g, protocolErrorf(command, "invalid replication group fences")
	}
	g.WritesFenced, g.ElectionsFenced = fields["writes_fenced"].Bool, fields["elections_fenced"].Bool
	if g.State == "bootstrapped" {
		g.GroupID, _ = fieldText(command, fields, "group_id")
		g.MemberID, _ = fieldText(command, fields, "member_id")
		g.Genesis, _ = fieldText(command, fields, "genesis")
		g.RosterDigest, _ = fieldText(command, fields, "roster_digest")
		if !groupHex(g.GroupID, 32) || strings.Trim(g.GroupID, "0") == "" || !isName(g.MemberID) ||
			!groupHex(g.Genesis, 64) || !groupHex(g.RosterDigest, 64) {
			return g, protocolErrorf(command, "invalid replication group identity")
		}
	}
	if _, ok := fields["role"]; !ok {
		// Before election admission SHOW may include the persisted term.
		// It does not bind the HELLO session to a serving term.
		if !g.WritesFenced || !g.ElectionsFenced {
			return g, protocolErrorf(command, "missing replication group role")
		}
		return g, nil
	}
	g.Term, err = fieldUint64(command, fields, "term")
	if err != nil || g.State != "bootstrapped" {
		return g, protocolErrorf(command, "invalid election term")
	}
	g.Role, _ = fieldText(command, fields, "role")
	switch g.Role {
	case "leader", "follower", "learner", "candidate", "removed", "fenced":
	default:
		return g, protocolErrorf(command, "invalid group role")
	}
	if g.LeaderID, err = fieldText(command, fields, "leader_id"); err != nil {
		return g, err
	}
	if g.LeaderEndpoint, err = fieldText(command, fields, "leader_endpoint"); err != nil {
		return g, err
	}
	if !g.WritesFenced && (g.ElectionsFenced || g.Role != "leader" || g.Term == 0) {
		return g, protocolErrorf(command, "inconsistent group write admission")
	}
	return g, nil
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

func groupRoster(reply Reply, info ReplicationGroup) ([]groupMember, error) {
	var members []groupMember
	listed := false
	for _, key := range []string{"voters", "incoming_voters", "learners"} {
		list, exists := reply.Lookup(key)
		if !exists && key != "voters" {
			continue
		}
		if list.Kind != ReplyArray || len(list.Array) > maxGroupMembers || (key == "voters" && len(list.Array) == 0) {
			return nil, protocolErrorf(showGroup, "invalid %s", key)
		}
		var previous string
		for _, entry := range list.Array {
			fields, err := replyFields(showGroup, entry)
			if err != nil || len(fields) != len(entry.Map) {
				return nil, protocolErrorf(showGroup, "invalid roster entry")
			}
			member, err := groupEndpoint(string(fields["member_id"].Bulk), string(fields["endpoint"].Bulk))
			if err != nil {
				return nil, err
			}
			if previous >= member.id {
				return nil, protocolErrorf(showGroup, "unordered or duplicate member in %s", key)
			}
			previous = member.id
			if member.id == info.MemberID && (info.Role != "leader" || key != "learners") {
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
		status, err := parseGroupInfo(showGroup, reply)
		if err != nil {
			return err
		}
		if status != *hello {
			if status.MemberID == hello.MemberID && status.Term >= hello.Term {
				if _, err := g.observe(cn.address, status); err != nil {
					return err
				}
			}
			return connectionErrorf("CONNECT", nil, "group state changed after login at %s", cn.address)
		}
		members, err = groupRoster(reply, status)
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
		if pass == 2 {
			cause := errors.Join(failures...)
			if cause != nil {
				return nil, connectionErrorf("CONNECT", cause, "no eligible group member for %s: %s", preference, cause)
			}
			return nil, connectionErrorf("CONNECT", nil, "no eligible group member for %s", preference)
		}
		if err := waitDiscovery(ctx, discoveryBackoff<<pass); err != nil {
			return nil, err
		}
	}
}

// Unknown statements and mixed transactions use the leader.
func groupRead(command string) bool {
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
