package chunkdb

import (
	"cmp"
	"context"
	"encoding/binary"
	"encoding/hex"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/chunkdb/chunkdb-go/v2/internal/routing"
)

// ReplicationGroup describes the local server's group membership. State is
// "standalone", "bootstrapped" for a member of a group, "waiting" for a server
// that looks for its group, or "joining" while a group admits it. Later servers
// can report other states. The identity fields and the log positions are set
// only for a member.
type ReplicationGroup struct {
	State string
	// WritesFenced is false only on a leader that takes writes now.
	WritesFenced bool
	// Reason says why a server without a group is still waiting, for example
	// "peer_unreachable" or "name_in_use". Detail explains it to people and
	// comes only from SHOW. Endpoint is the address that this server has asked
	// to join with. All three are empty on a member.
	Reason, Detail, Endpoint string
	// GroupID and Genesis are the same on every member.
	GroupID, Genesis string
	// MemberID is the name of the local member. Identity belongs to its data
	// directory for good: a member with a new disk has a new identity, also
	// under the old name.
	MemberID, Identity string
	// ConfigurationIndex is the index of the last committed log entry that
	// changed the members. Give it to [AtConfiguration].
	ConfigurationIndex uint64
	// Term is the local election term. It can be ahead of Committed.
	Term uint64
	// Role is "leader", "follower", "candidate", "learner", "joining",
	// "removed" or "fenced". A learner has no vote. A joining member is a
	// learner that still copies its first directory and serves no data. A
	// removed member is out of the group. A fenced member has failed and needs
	// a restart. Later servers can report other roles.
	Role string
	// LeaderID and LeaderEndpoint are hints and are empty while unknown. After
	// a transfer they can name a member that is not elected yet.
	LeaderID, LeaderEndpoint string
	// Voters, IncomingVoters and Learners are the committed members from SHOW.
	// Login omits them. During a voter change Voters is the old set and
	// IncomingVoters the new one. A removed member leaves all three.
	Voters, IncomingVoters, Learners []ReplicationVoter
	// Joining lists the servers that asked to join under the ID of another
	// member and wait for [Client.ReplaceReplicationGroupMember]. Only SHOW on
	// the leader reports them.
	Joining []ReplicationVoter
	// VotedFor is the ID of the member chosen in Term, from SHOW. If that
	// member has left the group, it is the identity.
	VotedFor string
	// Committed is the position of the last committed entry from SHOW. A nil
	// pointer means no position was reported, even at genesis.
	Committed *ReplicationPosition
	// Last is the durable log end, including uncommitted entries, and
	// AppliedIndex the last applied entry. Only SHOW reports both.
	Last         *ReplicationPosition
	AppliedIndex uint64
	// DurableIndex is the end of the synced local log and AppliedDurableIndex
	// the end of the entries that the tables hold durably. Only SHOW reports
	// them and Progress.
	DurableIndex, AppliedDurableIndex uint64
	// Progress lists the other members on the leader and is empty elsewhere.
	Progress []ReplicationProgress
	// FailuresTolerated is the number of voters that can fail now before
	// writes stop. Only SHOW on the leader reports it.
	FailuresTolerated *uint64
	// PendingChanges lists the changes of the members that are not complete.
	// Only SHOW on the leader reports it. It is empty but not nil if there is
	// none, and nil on another member or an earlier server.
	PendingChanges []ReplicationChange
	// EntryVersion is the newest kind of log entry that the program of this
	// member can store, and KnownFeatures the feature bits that it can open.
	// LogEntryVersion and LogFeatures are what its log and directory need. A
	// program can take over the directory if its EntryVersion is not below
	// LogEntryVersion and its KnownFeatures have every bit of LogFeatures.
	// Only SHOW reports them. They are nil on an earlier server.
	EntryVersion, KnownFeatures, LogEntryVersion, LogFeatures *uint64
	// Copy is how far this member is with a copy of the leader's directory, from
	// SHOW. It is nil if the member takes none. CopyReported is false on an
	// earlier server, which does not tell.
	Copy         *ReplicationCopy
	CopyReported bool
	// PeerSecretDigests has a digest of each peer secret that this member
	// accepts, first the one that it sends. Only SHOW with ADMIN on * reports
	// them. It is empty but not nil if the member cannot read its file, and nil
	// without that right, on a joining member or on an earlier server.
	PeerSecretDigests []string
}

// ReplicationCopy is how far a member is with its copy of the leader's
// directory. The numbers are those of the present try, or of the last one while
// none runs.
type ReplicationCopy struct {
	// State is "waiting" if no try runs, "preparing" while the leader makes its
	// own copy first, "copying", or "installing" while the member switches to
	// the copy. Later servers can report other states.
	State string
	// Bytes and Files are here already. The totals are nil until the leader has
	// told them.
	Bytes, Files           uint64
	TotalBytes, TotalFiles *uint64
	// FailedTries counts the tries that failed since the member needs the copy.
	FailedTries uint64
	// Idle is the time since the copy last got further than any try before. It
	// comes from the server, so the clock of this client does not matter.
	Idle time.Duration
}

// ReplicationChange is a change of the members that is not complete.
type ReplicationChange struct {
	// Kind is "join" for a server that becomes a learner, "add" for a learner
	// that gets a vote, "remove", or "replace" for a vote that moves to another
	// member. Later servers can report other kinds.
	Kind string
	// State is "proposed" before the first log entry of the change is
	// committed, "joint" while a write needs a majority of Voters and one of
	// IncomingVoters, or "waiting" while the successor still catches up. Later
	// servers can report other states.
	State string
	// MemberID and Identity name the member that the change is about, for
	// "replace" the one that loses its vote. They can be empty for a kind that
	// this client does not know.
	MemberID, Identity string
	// SuccessorID and SuccessorIdentity name the member that gets the vote of a
	// replaced one. Otherwise they are empty.
	SuccessorID, SuccessorIdentity string
	// FromConfiguration is the ConfigurationIndex before the change. Compare it
	// with the one that you gave to [AtConfiguration]. It is nil if the leader
	// does not know it any more.
	FromConfiguration *uint64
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
	// EntryVersion and KnownFeatures are those of the member's program, as it
	// last reported them to this leader. They are nil if it has not, and on an
	// earlier server, where [ReplicationGroup.EntryVersion] is nil too.
	EntryVersion, KnownFeatures *uint64
	// Copy is how far the member is with its copy, as it last told this leader.
	// It is nil if the member takes none or has not told. CopyReported is false
	// on an earlier server.
	Copy         *ReplicationCopy
	CopyReported bool
}

// ReplicationVoter is a member of the group. Use Identity as the key: a member
// that takes the vote of another one can share its MemberID and Endpoint.
type ReplicationVoter struct {
	MemberID, Identity, Endpoint string
	// Replaces is the identity of the voter whose vote this member takes, or
	// empty.
	Replaces string
	// WantsVote tells of an entry in Learners whether this member gets a vote
	// by itself once it has caught up. It is nil in the other lists and on an
	// earlier server.
	WantsVote *bool
}

// ReplicationPosition identifies a log entry. The zero value denotes genesis.
type ReplicationPosition struct {
	Term, Index uint64
}

const (
	showGroup  = "SHOW REPLICATION GROUP"
	alterGroup = "ALTER REPLICATION GROUP"
)

// ShowReplicationGroup returns this server's membership, election state and
// log positions. In a managed group the read preference selects the server. A
// server that looks for its group answers too, with the state "waiting" or
// "joining". See [Client.LeaderReplicationGroup] for the view of the leader.
func (c *Client) ShowReplicationGroup(ctx context.Context) (ReplicationGroup, error) {
	reply, err := c.call(ctx, showGroup, nil)
	if err != nil {
		return ReplicationGroup{}, err
	}
	return parseReplicationGroup(showGroup, reply)
}

// LeaderReplicationGroup is [Client.ShowReplicationGroup] on the leader, which
// alone reports Progress, Joining and FailuresTolerated. A managed client finds
// the leader whatever its read preference. A direct client gets an error unless
// its server leads.
func (c *Client) LeaderReplicationGroup(ctx context.Context) (ReplicationGroup, error) {
	g := c.opts.group
	if g != nil {
		ctx = withRoute(ctx, ReadLeader)
	}
	for attempt := 0; ; attempt++ {
		group, err := c.ShowReplicationGroup(ctx)
		if err != nil || group.Role == "leader" {
			return group, err
		}
		if g == nil || attempt == 1 {
			return ReplicationGroup{}, connectionErrorf(showGroup, nil, "this server does not lead its replication group; it reports %q as the leader", group.LeaderID)
		}
		// The leadership moved after the login of this session.
		g.retire()
	}
}

// ShowReplicationGroup runs [Client.ShowReplicationGroup] on a leased client.
func (p *Pool) ShowReplicationGroup(ctx context.Context) (ReplicationGroup, error) {
	return withPooledClient(ctx, p, func(ctx context.Context, c *Client) (ReplicationGroup, error) {
		return c.ShowReplicationGroup(ctx)
	})
}

// LeaderReplicationGroup runs [Client.LeaderReplicationGroup] on a leased client.
func (p *Pool) LeaderReplicationGroup(ctx context.Context) (ReplicationGroup, error) {
	return withPooledClient(ctx, p, func(ctx context.Context, c *Client) (ReplicationGroup, error) {
		return c.LeaderReplicationGroup(ctx)
	})
}

// MemberChangeOption limits a change of the members of a group.
type MemberChangeOption func(*memberChange)

type memberChange struct {
	guarded       bool
	configuration uint64
}

// AtConfiguration makes a change only while index is the present
// [ReplicationGroup.ConfigurationIndex]. Otherwise the leader refuses it with
// [ReasonConfigurationChanged], so a repeat after an unknown outcome does
// nothing twice.
func AtConfiguration(index uint64) MemberChangeOption {
	return func(change *memberChange) { change.guarded, change.configuration = true, index }
}

// AddReplicationGroupMember gives a learner of the group a vote (ALTER
// REPLICATION GROUP ADD MEMBER). If the learner replaces a voter, that voter
// leaves in the same change. It returns once the change is committed. It
// requires ADMIN on * and the leader, which a managed client finds.
//
// OUTCOME_UNKNOWN with [StageReplicationMembership] can still take effect. Look
// at [Client.LeaderReplicationGroup] before another change, or repeat a change
// that has [AtConfiguration].
func (c *Client) AddReplicationGroupMember(ctx context.Context, memberID string, opts ...MemberChangeOption) error {
	return c.changeMembers(ctx, "ADD", memberID, "", opts)
}

// RemoveReplicationGroupMember takes a voter or a learner out of the group for
// good (ALTER REPLICATION GROUP REMOVE MEMBER). While a learner replaces the
// voter of that ID, it takes out the learner and keeps the voter. The leader
// does not remove itself: move the leadership first with
// [Client.TransferReplicationLeadership]. See [Client.AddReplicationGroupMember].
func (c *Client) RemoveReplicationGroupMember(ctx context.Context, memberID string, opts ...MemberChangeOption) error {
	return c.changeMembers(ctx, "REMOVE", memberID, "", opts)
}

// ReplaceReplicationGroupMember replaces a voter (ALTER REPLICATION GROUP
// REPLACE MEMBER). A successor is a learner that has caught up. It takes the
// vote in one step, and the old member leaves.
//
// With an empty successor the leader admits the server that waits under the
// same ID, which [ReplicationGroup.Joining] lists. That server copies the data
// first and then takes the vote. The old member must be away. See
// [Client.AddReplicationGroupMember].
func (c *Client) ReplaceReplicationGroupMember(ctx context.Context, memberID, successor string, opts ...MemberChangeOption) error {
	with := ""
	if successor != "" {
		if !isMemberID(successor) || successor == memberID {
			return requestErrorf(alterGroup, "invalid successor %q", successor)
		}
		with = " WITH " + literal(successor)
	}
	return c.changeMembers(ctx, "REPLACE", memberID, with, opts)
}

func (c *Client) changeMembers(ctx context.Context, action, memberID, with string, opts []MemberChangeOption) error {
	if !isMemberID(memberID) {
		return requestErrorf(alterGroup, "invalid member ID %q", memberID)
	}
	var change memberChange
	for _, opt := range opts {
		if opt != nil {
			opt(&change)
		}
	}
	statement := alterGroup + " " + action + " MEMBER " + literal(memberID) + with
	if change.guarded {
		if change.configuration == 0 {
			return requestErrorf(alterGroup, "AtConfiguration takes the ConfigurationIndex of a member, which is never zero")
		}
		statement += " AT CONFIGURATION " + strconv.FormatUint(change.configuration, 10)
	}
	if err := c.requireFeature(ctx, alterGroup, "quorum_failover"); err != nil {
		return err
	}
	reply, err := c.call(ctx, statement, nil)
	if err != nil {
		return err
	}
	return expectSimple(reply, alterGroup, "OK")
}

// LeadershipTransfer names the leader after a transfer and its term.
type LeadershipTransfer struct {
	LeaderID, LeaderEndpoint string
	Term                     uint64
}

// transferTimeout covers the handover of a server with the default limits. New
// writes wait for at most two seconds of it for each member that is tried.
const transferTimeout = 15 * time.Second

// TransferReplicationLeadership lets another voter lead (ALTER REPLICATION
// GROUP TRANSFER LEADERSHIP) and returns once it is elected. No acknowledged
// write is lost. It requires ADMIN on *. The call has at least 15 seconds,
// also with a lower [Options.CommandTimeout].
//
// It is safe to repeat a transfer to a named member, also after a lost reply or
// OUTCOME_UNKNOWN with [StageReplicationTransfer]: a member that already leads
// answers with the same result. With an empty memberID the leader chooses the
// voter that has the most of the log. Do not repeat that blindly, because each
// repeat moves the leadership again. The client sends it again after a refusal
// only if the same member still leads.
//
// [ReasonTransferFailed] means that the members are the same and that the
// member that answers leads. If it had to win an election again, its term is a
// later one, and leases and transactions from before end with stale_term.
func (c *Client) TransferReplicationLeadership(ctx context.Context, memberID string) (LeadershipTransfer, error) {
	statement := alterGroup + " TRANSFER LEADERSHIP"
	if memberID != "" {
		if !isMemberID(memberID) {
			return LeadershipTransfer{}, requestErrorf(alterGroup, "invalid member ID %q", memberID)
		}
		statement += " TO " + literal(memberID)
	}
	if err := c.requireFeature(ctx, alterGroup, "quorum_failover"); err != nil {
		return LeadershipTransfer{}, err
	}
	if timeout := c.opts.commandTimeout; timeout > 0 && timeout < transferTimeout {
		limited, cancel := context.WithTimeout(ctx, transferTimeout)
		defer cancel()
		ctx = context.WithValue(limited, ownDeadline{}, true)
	}
	reply, err := c.call(ctx, statement, nil)
	if err != nil {
		return LeadershipTransfer{}, err
	}
	fields, err := replyFields(alterGroup, reply)
	if err != nil {
		return LeadershipTransfer{}, err
	}
	var transfer LeadershipTransfer
	if transfer.LeaderID, err = fieldText(alterGroup, fields, "leader_id"); err != nil {
		return LeadershipTransfer{}, err
	}
	if transfer.LeaderEndpoint, err = fieldText(alterGroup, fields, "leader_endpoint"); err != nil {
		return LeadershipTransfer{}, err
	}
	if transfer.Term, err = fieldUint64(alterGroup, fields, "term"); err != nil {
		return LeadershipTransfer{}, err
	}
	if !isMemberID(transfer.LeaderID) {
		return LeadershipTransfer{}, protocolErrorf(alterGroup, "invalid leader_id")
	}
	if g := c.opts.group; g != nil {
		// The next write asks the new leader at once instead of being refused.
		if info := c.ServerInfo(); info != nil && info.ReplicationGroup != nil && info.ReplicationGroup.MemberID != transfer.LeaderID {
			g.retire()
		}
	}
	return transfer, nil
}

// AddReplicationGroupMember runs [Client.AddReplicationGroupMember] on a leased client.
func (p *Pool) AddReplicationGroupMember(ctx context.Context, memberID string, opts ...MemberChangeOption) error {
	_, err := withPooledClient(ctx, p, func(ctx context.Context, c *Client) (struct{}, error) {
		return struct{}{}, c.AddReplicationGroupMember(ctx, memberID, opts...)
	})
	return err
}

// RemoveReplicationGroupMember runs [Client.RemoveReplicationGroupMember] on a leased client.
func (p *Pool) RemoveReplicationGroupMember(ctx context.Context, memberID string, opts ...MemberChangeOption) error {
	_, err := withPooledClient(ctx, p, func(ctx context.Context, c *Client) (struct{}, error) {
		return struct{}{}, c.RemoveReplicationGroupMember(ctx, memberID, opts...)
	})
	return err
}

// ReplaceReplicationGroupMember runs [Client.ReplaceReplicationGroupMember] on a leased client.
func (p *Pool) ReplaceReplicationGroupMember(ctx context.Context, memberID, successor string, opts ...MemberChangeOption) error {
	_, err := withPooledClient(ctx, p, func(ctx context.Context, c *Client) (struct{}, error) {
		return struct{}{}, c.ReplaceReplicationGroupMember(ctx, memberID, successor, opts...)
	})
	return err
}

// TransferReplicationLeadership runs [Client.TransferReplicationLeadership] on a leased client.
func (p *Pool) TransferReplicationLeadership(ctx context.Context, memberID string) (LeadershipTransfer, error) {
	return withPooledClient(ctx, p, func(ctx context.Context, c *Client) (LeadershipTransfer, error) {
		return c.TransferReplicationLeadership(ctx, memberID)
	})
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
	case "bootstrapped":
	default:
		// The server is in no group, or its state is newer than this client.
		// It serves nothing either way.
		g.WritesFenced = true
		for key, dst := range map[string]*string{"member_id": &g.MemberID, "endpoint": &g.Endpoint, "reason": &g.Reason, "detail": &g.Detail} {
			if _, ok := fields[key]; ok {
				if *dst, err = fieldText(command, fields, key); err != nil {
					return g, err
				}
			}
		}
		return g, nil
	}
	if fields["writes_fenced"].Kind != ReplyBoolean {
		return g, protocolErrorf(command, "invalid replication group write fence")
	}
	g.WritesFenced = fields["writes_fenced"].Bool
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

// parseElection reads the role and the leader. A member that reports no role
// takes no writes.
func parseElection(command string, fields map[string]Reply, g *ReplicationGroup) error {
	if _, ok := fields["role"]; !ok {
		if !g.WritesFenced {
			return protocolErrorf(command, "missing replication group role")
		}
		return nil
	}
	if _, ok := fields["term"]; !ok {
		return protocolErrorf(command, "invalid election term")
	}
	for key, dst := range map[string]*string{"role": &g.Role, "leader_id": &g.LeaderID, "leader_endpoint": &g.LeaderEndpoint} {
		var err error
		if *dst, err = fieldText(command, fields, key); err != nil {
			return err
		}
	}

	switch g.Role {
	case "leader", "follower", "learner", "joining", "candidate", "removed", "fenced":
		if !g.WritesFenced && (g.Role != "leader" || g.Term == 0) {
			return protocolErrorf(command, "inconsistent group write admission")
		}
	}
	// No route takes a member with a role that this client does not know.
	return nil
}

// parseGroupLog reads the members and log positions that only SHOW reports.
func parseGroupLog(command string, fields map[string]Reply, g *ReplicationGroup) error {
	for key, dst := range map[string]*[]ReplicationVoter{"voters": &g.Voters, "incoming_voters": &g.IncomingVoters, "learners": &g.Learners, "joining": &g.Joining} {
		list, ok := fields[key]
		if !ok && key != "voters" {
			continue
		}
		if list.Kind != ReplyArray {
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
			if wants, ok := voter["wants_vote"]; ok {
				if wants.Kind != ReplyBoolean {
					return protocolErrorf(command, "invalid wants_vote in %s", key)
				}
				v.WantsVote = &wants.Bool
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
	for key, dst := range map[string]**uint64{"entry_version": &g.EntryVersion, "known_features": &g.KnownFeatures,
		"log_entry_version": &g.LogEntryVersion, "log_features": &g.LogFeatures} {
		if *dst, err = optionalUint64(command, fields, key); err != nil {
			return err
		}
	}
	if g.Copy, g.CopyReported, err = parseCopy(command, fields); err != nil {
		return err
	}
	if err := parsePendingChanges(command, fields, g); err != nil {
		return err
	}
	if digests, ok := fields["peer_secret_digests"]; ok {
		if digests.Kind != ReplyArray {
			return protocolErrorf(command, "invalid peer_secret_digests")
		}
		g.PeerSecretDigests = make([]string, len(digests.Array))
		for i, digest := range digests.Array {
			if digest.Kind != ReplyBulk {
				return protocolErrorf(command, "invalid peer_secret_digests")
			}
			g.PeerSecretDigests[i] = string(digest.Bulk)
		}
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
		if p.EntryVersion, err = optionalUint64(command, member, "entry_version"); err != nil {
			return err
		}
		if p.KnownFeatures, err = optionalUint64(command, member, "known_features"); err != nil {
			return err
		}
		if p.Copy, p.CopyReported, err = parseCopy(command, member); err != nil {
			return err
		}
		g.Progress = append(g.Progress, p)
	}
	return nil
}

// optionalUint64 returns nil for a field that is missing or NULL.
func optionalUint64(command string, fields map[string]Reply, key string) (*uint64, error) {
	if value, ok := fields[key]; !ok || value.Kind == ReplyNull {
		return nil, nil
	}
	n, err := fieldUint64(command, fields, key)
	if err != nil {
		return nil, err
	}
	return &n, nil
}

// parseCopy also tells whether the server reports the field at all.
func parseCopy(command string, fields map[string]Reply) (*ReplicationCopy, bool, error) {
	value, ok := fields["copy"]
	if !ok || value.Kind == ReplyNull {
		return nil, ok, nil
	}
	entry, err := replyFields(command, value)
	if err != nil {
		return nil, true, err
	}
	var c ReplicationCopy
	if c.State, err = fieldText(command, entry, "state"); err != nil {
		return nil, true, err
	}
	var idle uint64
	for key, dst := range map[string]*uint64{"bytes": &c.Bytes, "files": &c.Files, "failed_tries": &c.FailedTries, "idle_ms": &idle} {
		if *dst, err = fieldUint64(command, entry, key); err != nil {
			return nil, true, err
		}
	}
	for key, dst := range map[string]**uint64{"total_bytes": &c.TotalBytes, "total_files": &c.TotalFiles} {
		if *dst, err = optionalUint64(command, entry, key); err != nil {
			return nil, true, err
		}
	}
	c.Idle = time.Duration(min(idle, math.MaxInt64/uint64(time.Millisecond))) * time.Millisecond
	return &c, true, nil
}

func parsePendingChanges(command string, fields map[string]Reply, g *ReplicationGroup) error {
	list, ok := fields["pending_changes"]
	if !ok {
		return nil
	}
	if list.Kind != ReplyArray {
		return protocolErrorf(command, "invalid pending_changes")
	}
	g.PendingChanges = make([]ReplicationChange, len(list.Array))
	for i, entry := range list.Array {
		change, err := replyFields(command, entry)
		if err != nil {
			return err
		}
		c := &g.PendingChanges[i]
		if c.Kind, err = fieldText(command, change, "kind"); err != nil {
			return err
		}
		if c.State, err = fieldText(command, change, "state"); err != nil {
			return err
		}
		known := c.Kind == "join" || c.Kind == "add" || c.Kind == "remove" || c.Kind == "replace"
		if !known {
			// It can have other fields, or these ones with another meaning.
			for key, dst := range map[string]*string{"member_id": &c.MemberID, "identity": &c.Identity,
				"successor_id": &c.SuccessorID, "successor_identity": &c.SuccessorIdentity} {
				if change[key].Kind == ReplyBulk {
					*dst = string(change[key].Bulk)
				}
			}
			if n, ok := change["from_configuration"].Uint64(); ok {
				c.FromConfiguration = &n
			}
			continue
		}
		members := map[string]*string{"member_id": &c.MemberID, "identity": &c.Identity}
		if c.Kind == "replace" {
			members["successor_id"], members["successor_identity"] = &c.SuccessorID, &c.SuccessorIdentity
		}
		for key, dst := range members {
			if *dst, err = fieldText(command, change, key); err != nil {
				return err
			}
		}
		if !isMemberID(c.MemberID) || !validIdentity(c.Identity) ||
			c.Kind == "replace" && (!isMemberID(c.SuccessorID) || !validIdentity(c.SuccessorIdentity)) {
			return protocolErrorf(command, "invalid member in pending_changes")
		}
		if c.FromConfiguration, err = optionalUint64(command, change, "from_configuration"); err != nil {
			return err
		}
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
	// selects 1, the index of the founder.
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
