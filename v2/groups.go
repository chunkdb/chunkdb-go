package chunkdb

import (
	"cmp"
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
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
	g := &groupState{id: opts.ID, preference: preference, generation: 1}
	if _, err := rand.Read(g.secret[:]); err != nil {
		return nil, connectionErrorf("", err, "read random bytes: %s", err)
	}
	return g, nil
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
	known []groupMember
	// seeds are the endpoints that the range map names for the group.
	seeds            []string
	configuration    uint64
	listed           bool
	term, generation uint64
	leader           string // identity
	serving          bool
	conflicted       bool
	retryAt          time.Time
	// leaderAddress is where the members say that the leader of term is.
	leaderAddress string
	// logins has the answers to each user and password that the clients of the
	// group log in with. The key is a digest under a random secret.
	secret [32]byte
	logins map[[sha256.Size]byte]*groupLogins
}

// groupLogins remembers by address how the servers answer one user and
// password. RotatePassword changes that of one client only. A server bans an address that fails too often, so nobody asks one
// again soon that has refused.
type groupLogins struct {
	// accepted holds the addresses of members that took the login.
	accepted map[string]bool
	refused  map[string]loginRefusal
	// asking holds the login on its way to each address. Another caller waits
	// for its answer first.
	asking map[string]*pendingLogin
}

type pendingLogin struct {
	done chan struct{}
	away error // Set before done closes if the server could not be reached.
}

type loginRefusal struct {
	at   time.Time
	term uint64 // The highest term known then.
	err  error
}

// refusalMemory is how long a refused login does not go to the same address
// again. A member that has joined meanwhile and leads is asked before that.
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

// knowsUsers reports a member that has the users of the group. A server that
// waits or joins can only take a user of its own.
func knowsUsers(info *ServerInfo) bool {
	group := info.ReplicationGroup
	return group != nil && group.State == "bootstrapped" && group.Role != "joining"
}

// loginsOf returns the answers to the present user and password of a client.
func (g *groupState) loginsOf(c *Client) *groupLogins {
	c.loginMu.Lock()
	user, password := c.opts.uri.User, c.opts.uri.Password
	c.loginMu.Unlock()
	digest := hmac.New(sha256.New, g.secret[:])
	fmt.Fprintf(digest, "%d %s%s", len(user), user, password)
	key := [sha256.Size]byte(digest.Sum(nil))
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.logins[key] == nil {
		if g.logins == nil {
			g.logins = make(map[[sha256.Size]byte]*groupLogins)
		}
		g.logins[key] = &groupLogins{}
	}
	return g.logins[key]
}

func (g *groupState) loginProven(l *groupLogins) bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	return len(l.accepted) != 0
}

// refusal returns the remembered refusal of an address that must not be asked
// again now.
func (g *groupState) refusal(l *groupLogins, address string) (loginRefusal, bool) {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.refusalLocked(l, address)
}

func (g *groupState) refusalLocked(l *groupLogins, address string) (loginRefusal, bool) {
	refusal, ok := l.refused[address]
	promoted := address == g.leaderAddress && g.term > refusal.term
	return refusal, ok && !promoted && time.Since(refusal.at) < refusalMemory
}

// refusals returns what the addresses that must not be asked now have said.
// wrong is the error of a member that took the login before and refuses it now,
// so the user or the password has changed. refused is one of another server.
func (g *groupState) refusals(l *groupLogins, addresses []string) (all []error, wrong, refused error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	for _, address := range addresses {
		refusal, ok := g.refusalLocked(l, address)
		if !ok {
			continue
		}
		all = append(all, fmt.Errorf("%s: %w", address, refusal.err))
		if !loginRefused(refusal.err) {
			continue
		}
		if refused == nil {
			refused = refusal.err
		}
		if wrong == nil && l.accepted[address] {
			wrong = refusal.err
		}
	}
	return all, wrong, refused
}

// noteLogin remembers the answer to a login.
func (g *groupState) noteLogin(l *groupLogins, address string, cn *conn, err error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	switch {
	case err == nil:
		delete(l.refused, address)
		if knowsUsers(cn.info) {
			if l.accepted == nil {
				l.accepted = make(map[string]bool)
			}
			l.accepted[address] = true
		}
	case loginRefused(err) || withoutUsers(err):
		if l.refused == nil {
			l.refused = make(map[string]loginRefusal)
		}
		l.refused[address] = loginRefusal{time.Now(), g.term, err}
		if withoutUsers(err) {
			delete(l.accepted, address) // It has a new directory.
		}
	}
}

// login dials for c, unless another caller learns meanwhile that the address
// refuses the login.
func (g *groupState) login(ctx context.Context, c *Client, l *groupLogins, address string, backup bool) (*conn, error) {
	dial := func() (*conn, error) {
		cn, err := c.dialAddress(ctx, backup, address)
		// If the password has changed meanwhile, nobody knows which one was sent.
		if g.loginsOf(c) == l {
			g.noteLogin(l, address, cn, err)
		}
		return cn, err
	}
	g.mu.Lock()
	asking := l.asking[address]
	if asking == nil {
		if l.asking == nil {
			l.asking = make(map[string]*pendingLogin)
		}
		own := &pendingLogin{done: make(chan struct{})}
		l.asking[address] = own
		g.mu.Unlock()
		cn, err := dial()
		if ctx.Err() == nil && isTransportFailure(err) {
			own.away = err
		}
		g.mu.Lock()
		delete(l.asking, address)
		g.mu.Unlock()
		close(own.done)
		return cn, err
	}
	g.mu.Unlock()
	select {
	case <-asking.done:
	case <-ctx.Done():
		return nil, timeoutErrorf("CONNECT", ctx.Err(), "%s", ctx.Err())
	}
	if refusal, ok := g.refusal(l, address); ok {
		return nil, refusal.err
	}
	if asking.away != nil {
		return nil, asking.away
	}
	return dial()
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
		g.term, g.leader, g.leaderAddress, g.conflicted, g.serving = info.Term, "", "", false, false
		g.generation++
	}
	if info.Term == g.term && info.LeaderEndpoint != "" {
		if leader, err := groupAddress(info.LeaderEndpoint); err == nil {
			g.leaderAddress = leader
		}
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

// groupID returns the ID of the group, or nothing before the first login.
func (g *groupState) groupID() string {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.id
}

func (g *groupState) setSeeds(addresses []string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if len(addresses) != 0 {
		g.seeds = addresses
	}
}

func (g *groupState) addresses(seeds []string) []string {
	g.mu.Lock()
	defer g.mu.Unlock()
	addresses := slices.Clone(seeds)
	for _, address := range g.seeds {
		if !slices.Contains(addresses, address) {
			addresses = append(addresses, address)
		}
	}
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
	// If every server that can be reached refuses the login, the user or the
	// password is wrong. A login that worked before can still work on a member
	// that is away now, unless one that took it refuses it now.
	known := false // Some member accepted the login.
	for pass := 0; ; pass++ {
		logins := g.loginsOf(c)
		proven := g.loginProven(logins)
		var selected *conn
		var failures []error
		var banned error
		electing, undecided := false, false
		tried := make(map[string]bool)
		for ctx.Err() == nil {
			// A login can replace the known members during the pass.
			addresses := g.addresses(c.opts.addresses)
			next := slices.IndexFunc(addresses, func(address string) bool {
				_, refused := g.refusal(logins, address)
				return !tried[address] && !refused
			})
			if next < 0 {
				break
			}
			address := addresses[next]
			tried[address] = true
			cn, err := g.login(ctx, c, logins, address, backup)
			if err == nil {
				known = known || knowsUsers(cn.info)
				err = c.probeGroup(ctx, cn)
				if err != nil {
					_ = cn.shutdown(err)
				}
			} else if loginRefused(err) || withoutUsers(err) {
				continue
			} else if IsReason(err, "auth_ban") {
				banned = cmp.Or(banned, err)
			} else if proven || !isTransportFailure(err) {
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
		if selected != nil {
			if ctx.Err() == nil && g.current(selected) && selected.terminalError() == nil {
				return selected, nil
			}
			_ = selected.shutdown(closedError("CONNECT"))
		}
		if err := ctx.Err(); err != nil {
			return nil, timeoutErrorf("CONNECT", err, "%s", err)
		}
		refusals, wrong, refused := g.refusals(logins, g.addresses(c.opts.addresses))
		failures = append(refusals, failures...)
		last := pass+1 >= electionPasses || (pass+1 >= discoveryPasses && !electing)
		if !known {
			switch {
			case wrong != nil:
				return nil, wrong
			case refused != nil && !proven && (last || !undecided):
				return nil, refused
			case banned != nil && (last || !undecided):
				return nil, banned
			}
		}
		if last {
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
