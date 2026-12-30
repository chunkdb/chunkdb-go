package chunkdb

import (
	"cmp"
	"context"
	"encoding/binary"
	"encoding/hex"
	"strings"

	"github.com/chunkdb/chunkdb-go/v2/internal/routing"
)

// ReplicationGroup describes the local server's group membership. State is
// "standalone", "bootstrap_required" or "bootstrapped". The identity fields
// are populated only after bootstrap.
type ReplicationGroup struct {
	State                         string
	WritesFenced, ElectionsFenced bool
	// GroupID and Genesis are the same on every member.
	GroupID, Genesis string
	// MemberID is the name of the local member. Identity belongs to its data
	// directory for good: a member with a new disk has a new identity, also
	// under the old name.
	MemberID, Identity string
	// ConfigurationIndex is the index of the last committed log entry that
	// changed the members, and 1 for the members of the bootstrap.
	ConfigurationIndex uint64
	// Term is the local election term. SHOW can report it before the member
	// takes part in elections. It can be ahead of Committed.
	Term uint64
	// Role is "leader", "follower", "candidate", "learner", "removed" or
	// "fenced". A removed member is out of the group. Role is empty before the
	// member takes part in elections and is independent of
	// [ServerInfo.ReplicationRole].
	Role string
	// LeaderID and LeaderEndpoint are hints and are empty while unknown.
	LeaderID, LeaderEndpoint string
	// Voters, IncomingVoters and Learners are the committed members from SHOW.
	// Login omits them. During a voter change Voters is the old set and
	// IncomingVoters the new one. A removed member leaves all three.
	Voters, IncomingVoters, Learners []ReplicationVoter
	// VotedFor is the ID of the member chosen in Term, from SHOW with
	// elections. If that member has left the group, it is the identity.
	VotedFor string
	// Committed is the position reported by SHOW when log fetch or election
	// state is available. A nil pointer means no position was reported, even
	// at genesis.
	Committed *ReplicationPosition
	// Last is the durable log end, including uncommitted entries, and
	// AppliedIndex the last applied entry. SHOW reports both with elections.
	Last         *ReplicationPosition
	AppliedIndex uint64
	// Mode is "synchronous" when the leader also takes writes to tables and
	// "membership" when it takes only membership changes. It is empty on a
	// server that does not report it.
	Mode string
	// DurableIndex is the end of the synced local log and AppliedDurableIndex
	// the end of the entries that the tables hold durably. Only SHOW in the
	// synchronous mode reports them and Progress.
	DurableIndex, AppliedDurableIndex uint64
	// Progress lists the other members on the leader and is empty elsewhere.
	Progress []ReplicationProgress
	// FailuresTolerated is the number of voters that can fail now before
	// writes stop. Only SHOW on a leader in the synchronous mode reports it.
	FailuresTolerated *uint64
}

// ReplicationProgress is the leader's view of another member. AppliedIndex is
// the last entry that the tables of the member had in its last answer.
// NeedsSnapshot reports that the member needs the leader's directory to
// continue.
type ReplicationProgress struct {
	MemberID, Identity         string
	Connected                  bool
	MatchedIndex, AppliedIndex uint64
	NeedsSnapshot              bool
}

// ReplicationVoter is a member of the group. Use Identity as the key: a member
// that takes the vote of another one can share its MemberID and Endpoint.
type ReplicationVoter struct {
	MemberID, Identity, Endpoint string
	// Replaces is the identity of the voter whose vote this member takes, or
	// empty.
	Replaces string
}

// ReplicationPosition identifies a log entry. The zero value denotes genesis.
type ReplicationPosition struct {
	Term, Index uint64
}

const showGroup = "SHOW REPLICATION GROUP"

// ShowReplicationGroup returns this server's membership, election state and
// log positions. In a managed group the read preference selects the server.
func (c *Client) ShowReplicationGroup(ctx context.Context) (ReplicationGroup, error) {
	reply, err := c.call(ctx, showGroup, nil)
	if err != nil {
		return ReplicationGroup{}, err
	}
	return parseReplicationGroup(showGroup, reply)
}

// ShowReplicationGroup runs [Client.ShowReplicationGroup] on a leased client.
func (p *Pool) ShowReplicationGroup(ctx context.Context) (ReplicationGroup, error) {
	return withPooledClient(ctx, p, func(ctx context.Context, c *Client) (ReplicationGroup, error) {
		return c.ShowReplicationGroup(ctx)
	})
}

// AddReplicationGroupMember gives a learner of the group a vote (ALTER
// REPLICATION GROUP ADD MEMBER). It returns once the change is
// committed. It requires ADMIN on * and the serving leader, which a managed
// group connection selects.
//
// OUTCOME_UNKNOWN with stage replication_membership can still take effect:
// check [Client.ShowReplicationGroup] on the serving leader before another
// change.
func (c *Client) AddReplicationGroupMember(ctx context.Context, memberID string) error {
	return c.alterGroup(ctx, "ADD", memberID)
}

// RemoveReplicationGroupMember removes a voter for good (ALTER REPLICATION
// GROUP REMOVE MEMBER). A later change of that member is refused with the
// reason unknown_member. See [Client.AddReplicationGroupMember].
func (c *Client) RemoveReplicationGroupMember(ctx context.Context, memberID string) error {
	return c.alterGroup(ctx, "REMOVE", memberID)
}

func (c *Client) alterGroup(ctx context.Context, action, memberID string) error {
	const command = "ALTER REPLICATION GROUP"
	if !isMemberID(memberID) {
		return requestErrorf(command, "invalid member ID %q", memberID)
	}
	if err := c.requireFeature(ctx, command, "quorum_failover"); err != nil {
		return err
	}
	reply, err := c.call(ctx, command+" "+action+" MEMBER "+literal(memberID), nil)
	if err != nil {
		return err
	}
	return expectSimple(reply, command, "OK")
}

// AddReplicationGroupMember runs [Client.AddReplicationGroupMember] on a leased client.
func (p *Pool) AddReplicationGroupMember(ctx context.Context, memberID string) error {
	_, err := withPooledClient(ctx, p, func(ctx context.Context, c *Client) (struct{}, error) {
		return struct{}{}, c.AddReplicationGroupMember(ctx, memberID)
	})
	return err
}

// RemoveReplicationGroupMember runs [Client.RemoveReplicationGroupMember] on a leased client.
func (p *Pool) RemoveReplicationGroupMember(ctx context.Context, memberID string) error {
	_, err := withPooledClient(ctx, p, func(ctx context.Context, c *Client) (struct{}, error) {
		return struct{}{}, c.RemoveReplicationGroupMember(ctx, memberID)
	})
	return err
}

func parseReplicationGroup(command string, reply Reply) (ReplicationGroup, error) {
	var g ReplicationGroup
	fields, err := replyFields(command, reply)
	if err != nil {
		return g, err
	}
	if len(fields) != len(reply.Map) {
		return g, protocolErrorf(command, "duplicate replication group field")
	}
	g.State, err = fieldText(command, fields, "state")
	if err != nil {
		return g, err
	}
	switch g.State {
	case "standalone":
		return g, nil
	case "bootstrap_required", "bootstrapped":
	default:
		return g, protocolErrorf(command, "invalid replication group state")
	}
	if fields["writes_fenced"].Kind != ReplyBoolean || fields["elections_fenced"].Kind != ReplyBoolean {
		return g, protocolErrorf(command, "invalid replication group fences")
	}
	g.WritesFenced = fields["writes_fenced"].Bool
	g.ElectionsFenced = fields["elections_fenced"].Bool
	if g.State == "bootstrapped" {
		for key, dst := range map[string]*string{"group_id": &g.GroupID, "member_id": &g.MemberID, "identity": &g.Identity, "genesis": &g.Genesis} {
			if *dst, err = fieldText(command, fields, key); err != nil || *dst == "" {
				return g, protocolErrorf(command, "invalid %s", key)
			}
		}
		if !validIdentity(g.GroupID) || !isMemberID(g.MemberID) || !validIdentity(g.Identity) || !groupHex(g.Genesis, 64) {
			return g, protocolErrorf(command, "invalid group identity")
		}
		if g.ConfigurationIndex, err = fieldUint64(command, fields, "configuration_index"); err != nil {
			return g, err
		}
	}
	if _, ok := fields["term"]; ok {
		if g.Term, err = fieldUint64(command, fields, "term"); err != nil {
			return g, err
		}
	}
	if err := parseElection(command, fields, &g); err != nil {
		return g, err
	}
	if command != showGroup {
		return g, nil
	}
	err = parseGroupLog(command, fields, &g)
	return g, err
}

// parseElection reads the fields a member adds once it takes part in
// elections. Without them both fences are closed.
func parseElection(command string, fields map[string]Reply, g *ReplicationGroup) error {
	if _, ok := fields["role"]; !ok {
		if !g.WritesFenced || !g.ElectionsFenced {
			return protocolErrorf(command, "missing replication group role")
		}
		return nil
	}
	if _, ok := fields["term"]; !ok || g.State != "bootstrapped" {
		return protocolErrorf(command, "invalid election term")
	}
	for key, dst := range map[string]*string{"role": &g.Role, "leader_id": &g.LeaderID, "leader_endpoint": &g.LeaderEndpoint} {
		var err error
		if *dst, err = fieldText(command, fields, key); err != nil {
			return err
		}
	}
	if _, ok := fields["mode"]; ok {
		var err error
		if g.Mode, err = fieldText(command, fields, "mode"); err != nil {
			return err
		}
	}
	switch g.Role {
	case "leader", "follower", "learner", "candidate", "removed", "fenced":
	default:
		return protocolErrorf(command, "invalid group role")
	}
	if !g.WritesFenced && (g.ElectionsFenced || g.Role != "leader" || g.Term == 0) {
		return protocolErrorf(command, "inconsistent group write admission")
	}
	return nil
}

// parseGroupLog reads the members and log positions that only SHOW reports.
func parseGroupLog(command string, fields map[string]Reply, g *ReplicationGroup) error {
	for key, dst := range map[string]*[]ReplicationVoter{"voters": &g.Voters, "incoming_voters": &g.IncomingVoters, "learners": &g.Learners} {
		list, ok := fields[key]
		if !ok && key != "voters" {
			continue
		}
		if list.Kind != ReplyArray || (g.State == "bootstrap_required" && len(list.Array) != 0) {
			return protocolErrorf(command, "invalid %s", key)
		}
		*dst = make([]ReplicationVoter, len(list.Array))
		for i, entry := range list.Array {
			voter, err := replyFields(command, entry)
			if err != nil {
				return err
			}
			v := &(*dst)[i]
			for key, dst := range map[string]*string{"member_id": &v.MemberID, "identity": &v.Identity, "endpoint": &v.Endpoint} {
				if *dst, err = fieldText(command, voter, key); err != nil {
					return err
				}
			}
			if _, ok := voter["replaces"]; ok {
				if v.Replaces, err = fieldText(command, voter, "replaces"); err != nil {
					return err
				}
			}
			if !isMemberID(v.MemberID) || !validIdentity(v.Identity) || (v.Replaces != "" && !validIdentity(v.Replaces)) {
				return protocolErrorf(command, "invalid member in %s", key)
			}
		}
	}
	for prefix, dst := range map[string]**ReplicationPosition{"commit": &g.Committed, "last": &g.Last} {
		_, term := fields[prefix+"_term"]
		_, index := fields[prefix+"_index"]
		if !term && !index {
			continue
		}
		t, err := fieldUint64(command, fields, prefix+"_term")
		if err != nil {
			return err
		}
		n, err := fieldUint64(command, fields, prefix+"_index")
		if err != nil {
			return err
		}
		*dst = &ReplicationPosition{Term: t, Index: n}
	}
	var err error
	if _, ok := fields["voted_for"]; ok {
		if g.VotedFor, err = fieldText(command, fields, "voted_for"); err != nil {
			return err
		}
	}
	for key, dst := range map[string]*uint64{"applied_index": &g.AppliedIndex, "durable_index": &g.DurableIndex, "applied_durable_index": &g.AppliedDurableIndex} {
		if _, ok := fields[key]; !ok {
			continue
		}
		if *dst, err = fieldUint64(command, fields, key); err != nil {
			return err
		}
	}
	if _, ok := fields["failures_tolerated"]; ok {
		tolerated, err := fieldUint64(command, fields, "failures_tolerated")
		if err != nil {
			return err
		}
		g.FailuresTolerated = &tolerated
	}
	progress, ok := fields["progress"]
	if !ok {
		return nil
	}
	if progress.Kind != ReplyArray {
		return protocolErrorf(command, "invalid progress")
	}
	for _, entry := range progress.Array {
		member, err := replyFields(command, entry)
		if err != nil {
			return err
		}
		var p ReplicationProgress
		if p.MemberID, err = fieldText(command, member, "member_id"); err != nil {
			return err
		}
		if p.Identity, err = fieldText(command, member, "identity"); err != nil {
			return err
		}
		if !isMemberID(p.MemberID) || !validIdentity(p.Identity) {
			return protocolErrorf(command, "invalid member in progress")
		}
		if p.MatchedIndex, err = fieldUint64(command, member, "matched_index"); err != nil {
			return err
		}
		if p.AppliedIndex, err = fieldUint64(command, member, "applied_index"); err != nil {
			return err
		}
		if member["connected"].Kind != ReplyBoolean || member["needs_snapshot"].Kind != ReplyBoolean {
			return protocolErrorf(command, "invalid progress flags")
		}
		p.Connected, p.NeedsSnapshot = member["connected"].Bool, member["needs_snapshot"].Bool
		g.Progress = append(g.Progress, p)
	}
	return nil
}

func groupHex(s string, size int) bool {
	return len(s) == size && strings.Trim(s, "0123456789abcdef") == ""
}

// validIdentity checks a group ID or a member identity.
func validIdentity(id string) bool {
	return groupHex(id, 32) && strings.Trim(id, "0") != ""
}

// Member IDs allow more than CQL names: a hyphen, and a digit at the start.
func isMemberID(id string) bool {
	return id != "" && len(id) <= 64 && id[0] != '_' && id[0] != '-' &&
		strings.Trim(id, "abcdefghijklmnopqrstuvwxyz0123456789_-") == ""
}

// peerUser is the login name that the members of a group share. It is no user.
const peerUser = "chunkdb.peer"

// ReplicationPeerOptions names the group, the sender and the server to dial.
// [Client.ShowReplicationGroup] reports the group values and each member.
type ReplicationPeerOptions struct {
	// Secret is the secret that all members of the group share: the first line
	// of the file that --replication-peer-secret-file names on the server.
	Secret           string
	GroupID, Genesis string
	// MemberID, Identity and Endpoint describe the sender. They must equal
	// what the receiver's log has for that identity.
	MemberID, Identity, Endpoint string
	// Learner reports that the sender has no vote.
	Learner bool
	// AdmittedIndex is the index of the log entry that added the sender. Zero
	// selects 1, the index of a bootstrap member.
	AdmittedIndex uint64
	// ReceiverIdentity is the identity expected at the configured endpoint.
	ReceiverIdentity string
}

// record encodes the member record that a peer sends with its greeting.
func (o ReplicationPeerOptions) record() []byte {
	body, _ := hex.DecodeString(o.Identity)
	state := byte(1)
	if o.Learner {
		state = 0
	}
	body = append(body, state, 0)
	body = binary.LittleEndian.AppendUint64(body, cmp.Or(o.AdmittedIndex, 1))
	body = append(body, make([]byte, 16)...) // The sender replaces no voter.
	for _, text := range []string{o.MemberID, o.Endpoint} {
		body = append(append(body, byte(len(text))), text...)
	}
	return append(binary.LittleEndian.AppendUint16(nil, uint16(len(body))), body...)
}

// ReplicationPeer owns a single admitted connection. It never reconnects.
// Close it before opening another session to the same receiver.
type ReplicationPeer struct {
	client *Client
	cn     *conn
}

// OpenReplicationPeer logs in as a member of the group on a separate connection
// to the configured endpoint and checks the receiver's identity. The login uses
// [ReplicationPeerOptions.Secret] and not the user of the client. It requires a
// single address, verified TLS and channel binding.
func (c *Client) OpenReplicationPeer(ctx context.Context, opts ReplicationPeerOptions) (*ReplicationPeer, error) {
	const command = "REPLICATION HELLO"
	c.mu.Lock()
	closed := c.closed
	c.mu.Unlock()
	if closed {
		return nil, closedError(command)
	}
	peer := c.copyOptions()
	if len(peer.opts.addresses) != 0 || !peer.opts.tls || peer.opts.tlsInsecure || peer.opts.channelBinding == ChannelBindingOff {
		return nil, requestErrorf(command, "configure one endpoint with verified TLS and channel binding")
	}
	if opts.Secret == "" || strings.ContainsAny(opts.Secret, "\r\n") {
		return nil, requestErrorf(command, "supply the first line of the peer secret file, without the line end")
	}
	if !validIdentity(opts.GroupID) || !groupHex(opts.Genesis, 64) || !validIdentity(opts.Identity) || !validIdentity(opts.ReceiverIdentity) || opts.Identity == opts.ReceiverIdentity {
		return nil, requestErrorf(command, "supply the group ID, the genesis and distinct sender and receiver identities")
	}
	if _, err := groupAddress(opts.Endpoint); err != nil || !isMemberID(opts.MemberID) {
		return nil, requestErrorf(command, "supply the member ID and the chunks:// endpoint of the sender")
	}
	peer.opts.uri.User, peer.opts.uri.Password = peerUser, opts.Secret
	peer.opts.channelBinding = ChannelBindingRequire
	cn, err := peer.connection(ctx)
	if err != nil {
		return nil, err
	}
	p := &ReplicationPeer{client: peer, cn: cn}
	if err := p.admit(ctx, opts); err != nil {
		_ = p.Close()
		return nil, err
	}
	return p, nil
}

func (p *ReplicationPeer) admit(ctx context.Context, opts ReplicationPeerOptions) error {
	const command = "REPLICATION HELLO"
	statement := command + " " + literal(opts.GroupID) + " " + literal(opts.Identity) + " " + literal(opts.Genesis) + " $1"
	reply, err := p.execute(ctx, command, statement, [][]byte{opts.record()})
	if err != nil {
		return err
	}
	g, err := parseReplicationGroup(command, reply)
	if err != nil {
		return err
	}
	if g.State != "bootstrapped" || g.GroupID != opts.GroupID || g.Identity != opts.ReceiverIdentity || g.Genesis != opts.Genesis {
		return protocolErrorf(command, "replication peer identity did not match")
	}
	return nil
}

// Do sends one peer statement, such as REPLICATION FETCH SNAPSHOT, and returns
// its raw reply. The session has no rights: it takes only REPLICATION statements
// and PING. The fragments of one snapshot must come from one session.
func (p *ReplicationPeer) Do(ctx context.Context, statement string, params ...[]byte) (Reply, error) {
	return p.execute(ctx, routing.Command(statement), statement, params)
}

func (p *ReplicationPeer) execute(ctx context.Context, command, statement string, params [][]byte) (Reply, error) {
	if err := checkLimits(p.cn.info, command, statement, params); err != nil {
		return Reply{}, err
	}
	return p.client.execOn(ctx, p.cn, command, statement, params)
}

// Close releases the peer session.
func (p *ReplicationPeer) Close() error { return p.client.Close() }
