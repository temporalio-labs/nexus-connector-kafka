package kafka

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"
)

// GroupMember reads the topic as a live member of a consumer group. Kafka splits the topic's
// partitions among the group's members, so running more members spreads the load, up to one per
// partition.
//
// Nothing is committed until Commit. While a message is out, the group can't rebalance, so the
// partition it came from stays this member's until it is committed or released. A rebalance that
// waits too long gets the member kicked out of the group, so when one is waiting, RebalanceWanted
// says so, and the message should be committed or released quickly.
type GroupMember struct {
	client    *kgo.Client
	ready     chan struct{} // closed once client is set, for the callbacks that use it
	topic     string
	group     string
	startFrom StartFrom

	// committingStarts is set while chooseStarts commits, for groupLogger.
	committingStarts atomic.Bool

	mu       sync.Mutex
	wanted   chan struct{}  // closed when a rebalance is waiting for the message that is out
	assigned map[int32]bool // the partitions the group has given this member
}

// NewGroupMember joins group for topic. A partition the group has no committed offset for, or
// whose committed offset is no longer in the log, starts where startFrom says (see startOffset).
func NewGroupMember(cfg Config, topic, group string, startFrom StartFrom) (*GroupMember, error) {
	reset := kgo.NewOffset().AtStart()
	if startFrom == StartFromNewest {
		reset = kgo.NewOffset().AtEnd()
	}
	m := &GroupMember{
		ready: make(chan struct{}), topic: topic, group: group, startFrom: startFrom,
		wanted: make(chan struct{}), assigned: map[int32]bool{},
	}
	client, err := kgo.NewClient(cfg.readOpts(
		kgo.ConsumerGroup(group),
		kgo.ConsumeTopics(topic),
		kgo.ConsumeResetOffset(reset), // not normally used: chooseStarts resolves every start
		kgo.DisableAutoCommit(),
		kgo.BlockRebalanceOnPoll(),
		kgo.OnPartitionsCallbackBlocked(func(context.Context, *kgo.Client) { m.rebalanceWaiting() }),
		kgo.AdjustFetchOffsetsFn(m.chooseStarts),
		kgo.OnPartitionsAssigned(func(_ context.Context, _ *kgo.Client, p map[string][]int32) { m.assign(p) }),
		kgo.OnPartitionsRevoked(func(_ context.Context, _ *kgo.Client, p map[string][]int32) { m.unassign(p, false) }),
		kgo.OnPartitionsLost(func(_ context.Context, _ *kgo.Client, p map[string][]int32) { m.unassign(p, true) }),
		kgo.WithLogger(groupLogger{Logger: clientLogger{level: cfg.clientLogLevel()}, committingStarts: &m.committingStarts}),
	)...)
	if err != nil {
		return nil, fmt.Errorf("create Kafka consumer: %w", err)
	}
	m.client = client
	close(m.ready)
	return m, nil
}

// chooseStarts runs when the member is given partitions, after the group's committed offsets are
// fetched and before consuming starts. Where StartFrom decides a partition's start, it commits
// that start before anything is read. Otherwise nothing would record it: a message released before
// the group's first commit, or a member that stopped before it, would leave the next member to
// choose again, and starting from newest that skips the message.
func (m *GroupMember) chooseStarts(ctx context.Context, fetched map[string]map[int32]kgo.Offset) (map[string]map[int32]kgo.Offset, error) {
	<-m.ready
	parts := fetched[m.topic]
	if len(parts) == 0 {
		return fetched, nil
	}
	starts, ends, err := listBounds(ctx, kadm.NewClient(m.client), m.topic)
	if err != nil {
		return nil, err
	}
	groupStarted, err := m.groupStarted(ctx, parts)
	if err != nil {
		return nil, err
	}
	chosen := map[int32]kgo.EpochOffset{}
	for part, off := range parts {
		committed := off.EpochOffset().Offset // negative if the group has no commit for it
		start, _ := starts.Lookup(m.topic, part)
		end, _ := ends.Lookup(m.topic, part)
		from := startOffset(committed, committed >= 0, start.Offset, end.Offset, m.startFrom, groupStarted)
		if committed < 0 && groupStarted && m.startFrom == StartFromNewest {
			slog.Info("A partition new to the consumer group starts at its oldest message, though startFrom is newest: "+
				"the group already reads the topic, so this partition was added since", "topic", m.topic, "partition", part, "startingAt", from)
		}
		if committed >= 0 && from != committed {
			m.warnCommitGone(part, committed, start.Offset, end.Offset, from)
		}
		if from != committed {
			chosen[part] = kgo.EpochOffset{Epoch: -1, Offset: from}
			parts[part] = kgo.NewOffset().At(from).WithEpoch(-1)
		}
	}
	if len(chosen) == 0 {
		return fetched, nil
	}
	var commitErr error
	m.committingStarts.Store(true)
	defer m.committingStarts.Store(false)
	m.client.CommitOffsetsSync(ctx, map[string]map[int32]kgo.EpochOffset{m.topic: chosen},
		func(_ *kgo.Client, _ *kmsg.OffsetCommitRequest, resp *kmsg.OffsetCommitResponse, err error) {
			if err != nil {
				commitErr = err
				return
			}
			for _, t := range resp.Topics {
				for _, p := range t.Partitions {
					commitErr = errors.Join(commitErr, kerr.ErrorForCode(p.ErrorCode))
				}
			}
		})
	if commitErr != nil {
		return nil, fmt.Errorf("commit the starts chosen for %q: %w", m.topic, commitErr)
	}
	return fetched, nil
}

// groupStarted reports whether the group has a committed offset on any partition of the topic, for
// startOffset. It matters only for newest and a partition with no commit. The assigned partitions'
// commits (parts) usually answer it; otherwise it asks Kafka for the group's commits on the whole
// topic, since another member may hold the partitions that have them.
func (m *GroupMember) groupStarted(ctx context.Context, parts map[int32]kgo.Offset) (bool, error) {
	if m.startFrom != StartFromNewest {
		return false, nil
	}
	uncommitted := false
	for _, off := range parts {
		if off.EpochOffset().Offset >= 0 {
			return true, nil
		}
		uncommitted = true
	}
	if !uncommitted {
		return false, nil
	}
	resps, err := kadm.NewClient(m.client).FetchOffsets(ctx, m.group)
	if err == nil {
		err = resps.Error()
	}
	if err != nil {
		return false, fmt.Errorf("fetch the committed offsets of group %q: %w", m.group, err)
	}
	for _, r := range resps[m.topic] {
		if r.At >= 0 {
			return true, nil
		}
	}
	return false, nil
}

// warnCommitGone logs that the group's committed offset for part is no longer in the log, so
// startFrom chose where to start instead: retention removed it (such as after an outage longer than
// the topic's retention), or the topic was deleted and created again.
func (m *GroupMember) warnCommitGone(part int32, committed, oldest, end, from int64) {
	attrs := []any{"topic", m.topic, "partition", part, "committed", committed, "oldest", oldest, "end", end,
		"startFrom", m.startFrom, "startingAt", from}
	if m.startFrom == StartFromNewest {
		// Every message still in the partition is skipped, besides those retention removed.
		attrs = append(attrs, "skippingAbout", end-oldest)
	}
	slog.Warn("The consumer group's committed offset is no longer in the partition: retention removed it, or the topic "+
		"was deleted and created again; starting where startFrom says", attrs...)
}

// Identity asks Kafka for the topic's identity, through the member's own connection. It asks every
// time, so it notices a topic deleted and created again.
func (m *GroupMember) Identity(ctx context.Context) (TopicIdentity, error) {
	return identify(ctx, m.client, m.topic)
}

// RebalanceWanted returns a channel that is closed when a rebalance is waiting for the message that
// is out. Commit or Release the message to let it go ahead.
func (m *GroupMember) RebalanceWanted() <-chan struct{} {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.wanted
}

func (m *GroupMember) rebalanceWaiting() {
	m.mu.Lock()
	defer m.mu.Unlock()
	select {
	case <-m.wanted:
	default:
		close(m.wanted)
	}
}

// resetRebalanceWanted starts reading a new message with no rebalance waiting.
func (m *GroupMember) resetRebalanceWanted() {
	m.mu.Lock()
	defer m.mu.Unlock()
	select {
	case <-m.wanted:
		m.wanted = make(chan struct{})
	default:
	}
}

// Message is one message read by a GroupMember, or none, when a rebalance is waiting. Commit it
// once it is delivered.
type Message struct {
	Record Record
	raw    *kgo.Record // nil if there is no message
}

// Empty reports whether m holds no message: Next returned because a rebalance is waiting.
func (m Message) Empty() bool { return m.raw == nil }

// Next waits for the next message and returns it. It returns an empty Message at once if a
// rebalance is waiting, so the caller can commit it (letting the rebalance go ahead) and call Next
// again.
func (m *GroupMember) Next(ctx context.Context) (Message, error) {
	m.resetRebalanceWanted()
	pollCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	go func() {
		select {
		case <-m.RebalanceWanted():
			cancel()
		case <-pollCtx.Done():
		}
	}()
	for {
		fetches := m.client.PollRecords(pollCtx, 1)
		if fetches.IsClientClosed() {
			m.client.AllowRebalance()
			return Message{}, errors.New("the Kafka client is closed")
		}
		if err := ctx.Err(); err != nil {
			m.client.AllowRebalance()
			return Message{}, err
		}
		if err := fetchErrors(fetches); err != nil {
			m.client.AllowRebalance()
			return Message{}, err
		}
		if recs := fetches.Records(); len(recs) > 0 {
			return Message{Record: toRecord(recs[0]), raw: recs[0]}, nil
		}
		if pollCtx.Err() != nil {
			return Message{}, nil // a rebalance is waiting
		}
	}
}

// Commit commits the message, so the group resumes after it, and lets the group rebalance again.
func (m *GroupMember) Commit(ctx context.Context, msg Message) error {
	defer m.client.AllowRebalance()
	if msg.raw == nil {
		return nil
	}
	if err := m.client.CommitRecords(ctx, msg.raw); err != nil {
		return fmt.Errorf("commit offsets: %w", err)
	}
	return nil
}

// Release gives up a message without committing it and lets the group rebalance. Its partition is
// rewound to it, so whichever member has the partition next, this one or another, reads it again.
func (m *GroupMember) Release(msg Message) {
	if msg.raw != nil {
		// Rewinding is safe here: the rebalance is still blocked, so the partition is still ours.
		m.client.SetOffsets(map[string]map[int32]kgo.EpochOffset{m.topic: {
			msg.raw.Partition: {Epoch: msg.raw.LeaderEpoch, Offset: msg.raw.Offset},
		}})
	}
	m.client.AllowRebalance()
}

// fetchErrors returns the errors in fetches that should end a read. A context error only means a
// poll was cut short. franz-go reports data loss (records removed before they were read, after
// which it resumes from the oldest left) and a lost group session (after which it rejoins) to
// inform, and recovers from both itself, so they are logged rather than returned.
func fetchErrors(fetches kgo.Fetches) error {
	var errs error
	fetches.EachError(func(topic string, part int32, err error) {
		var dataLoss *kgo.ErrDataLoss
		var lostSession *kgo.ErrGroupSession
		switch {
		case errors.Is(err, context.DeadlineExceeded), errors.Is(err, context.Canceled):
		case errors.As(err, &dataLoss), errors.As(err, &lostSession):
			slog.Warn("Kafka reported a problem and recovered", "topic", topic, "partition", part, "error", err)
		default:
			errs = errors.Join(errs, fmt.Errorf("fetch %s[%d]: %w", topic, part, err))
		}
	})
	return errs
}

// Close leaves the group, so its partitions go to the other members at once. A message that wasn't
// committed is read again by whichever member gets its partitions.
func (m *GroupMember) Close() {
	// Leaving is a rebalance, which waits for AllowRebalance while a message is out.
	m.client.AllowRebalance()
	m.client.Close()
}

// assign records and logs partitions the group gave this member.
func (m *GroupMember) assign(p map[string][]int32) {
	parts := p[m.topic]
	if len(parts) == 0 {
		return
	}
	m.mu.Lock()
	for _, n := range parts {
		m.assigned[n] = true
	}
	m.mu.Unlock()
	slog.Info("The consumer group gave this Inbound Connector partitions", "topic", m.topic, "partitions", sorted(parts), "now", m.Partitions())
}

// unassign records and logs partitions taken from this member: revoked in a rebalance, or lost,
// which happens when the member's group session ended, such as after Kafka was unreachable.
func (m *GroupMember) unassign(p map[string][]int32, lost bool) {
	parts := p[m.topic]
	if len(parts) == 0 {
		return
	}
	m.mu.Lock()
	for _, n := range parts {
		delete(m.assigned, n)
	}
	m.mu.Unlock()
	if lost {
		slog.Warn("This Inbound Connector lost partitions: its consumer group session ended, such as when Kafka was "+
			"unreachable; it rejoins the group by itself", "topic", m.topic, "partitions", sorted(parts), "now", m.Partitions())
		return
	}
	slog.Info("The consumer group took partitions from this Inbound Connector: a rebalance, or it is leaving the group", "topic", m.topic,
		"partitions", sorted(parts), "now", m.Partitions())
}

// Partitions is the partitions this member has now, in order.
func (m *GroupMember) Partitions() []int32 {
	m.mu.Lock()
	defer m.mu.Unlock()
	out := make([]int32, 0, len(m.assigned))
	for n := range m.assigned {
		out = append(out, n)
	}
	slices.Sort(out)
	return out
}

func sorted(parts []int32) []int32 {
	out := slices.Clone(parts)
	slices.Sort(out)
	return out
}
