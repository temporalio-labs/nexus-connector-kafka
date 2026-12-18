package kafka

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sync"

	"github.com/twmb/franz-go/pkg/kgo"
)

// GroupMember reads the topic as a live member of a consumer group. Kafka splits the topic's
// partitions among the group's members, so running more members spreads the load, up to one per
// partition.
//
// It is an ordinary at-least-once consumer: Done marks a message handled, and franz-go commits
// marked messages every few seconds, when partitions are taken from the member, and when it
// closes. A message that wasn't committed, after a crash or a rebalance, is read again by
// whichever member has its partition next.
type GroupMember struct {
	client *kgo.Client
	topic  string
	group  string

	mu          sync.Mutex
	assigned    map[int32]bool // the partitions the group has given this member
	identity    *TopicIdentity // the topic's identity, asked for once after each assignment; nil until then
	assignments int            // counts assignments, so an identity asked for before one isn't kept after it

	polled []*kgo.Record // records polled and not yet returned by Next; only Next uses it
}

// NewGroupMember joins group for topic. A partition the group has never committed starts where
// startFrom says. A committed offset that retention has since removed resumes at the oldest message
// left (franz-go's default ConsumeResetOffset), whatever startFrom says.
func NewGroupMember(cfg Config, topic, group string, startFrom StartFrom) (*GroupMember, error) {
	start := kgo.NewOffset().AtStart()
	if startFrom == StartFromNewest {
		start = kgo.NewOffset().AtEnd()
	}
	m := &GroupMember{topic: topic, group: group, assigned: map[int32]bool{}}
	client, err := kgo.NewClient(cfg.readOpts(
		kgo.ConsumerGroup(group),
		kgo.ConsumeTopics(topic),
		kgo.ConsumeStartOffset(start),
		kgo.AutoCommitMarks(),
		kgo.OnPartitionsAssigned(func(_ context.Context, _ *kgo.Client, p map[string][]int32) { m.assign(p) }),
		kgo.OnPartitionsRevoked(m.revoked),
		kgo.OnPartitionsLost(func(_ context.Context, _ *kgo.Client, p map[string][]int32) { m.unassign(p, true) }),
	)...)
	if err != nil {
		return nil, fmt.Errorf("create Kafka consumer: %w", err)
	}
	m.client = client
	return m, nil
}

// revoked commits the marked messages, as franz-go's own OnPartitionsRevoked does (setting one
// replaces it), so the partitions' next member starts after them; then it records the change.
func (m *GroupMember) revoked(ctx context.Context, cl *kgo.Client, p map[string][]int32) {
	if err := cl.CommitMarkedOffsets(ctx); err != nil {
		slog.Warn("Could not commit before giving up partitions; their next reader reads some messages again",
			"topic", m.topic, "error", err)
	}
	m.unassign(p, false)
}

// Identity is the topic's identity. It is asked for from Kafka once after each assignment, through
// the member's own connection, and kept until the next: a topic deleted and created again is
// assigned again.
func (m *GroupMember) Identity(ctx context.Context) (TopicIdentity, error) {
	m.mu.Lock()
	cached, assignments := m.identity, m.assignments
	m.mu.Unlock()
	if cached != nil {
		return *cached, nil
	}
	id, err := identify(ctx, m.client, m.topic)
	if err != nil {
		return TopicIdentity{}, err
	}
	m.mu.Lock()
	if m.assignments == assignments {
		m.identity = &id
	}
	m.mu.Unlock()
	return id, nil
}

// Message is one message read by a GroupMember. Mark it Done once it is handled.
type Message struct {
	Record Record
	raw    *kgo.Record
}

// Next waits for the next message and returns it: each partition's messages in offset order. A
// message polled from a partition the member has since lost is skipped: its next member reads it.
func (m *GroupMember) Next(ctx context.Context) (Message, error) {
	for {
		for len(m.polled) > 0 {
			rec := m.polled[0]
			m.polled = m.polled[1:]
			if m.owns(rec.Partition) {
				return Message{Record: toRecord(rec), raw: rec}, nil
			}
		}
		fetches := m.client.PollFetches(ctx)
		if fetches.IsClientClosed() {
			return Message{}, errors.New("the Kafka client is closed")
		}
		if err := ctx.Err(); err != nil {
			return Message{}, err
		}
		if err := fetchErrors(fetches); err != nil {
			return Message{}, err
		}
		m.polled = fetches.Records()
	}
}

// Done marks msg handled, so it is committed with the next commit.
func (m *GroupMember) Done(msg Message) {
	m.client.MarkCommitRecords(msg.raw)
}

func (m *GroupMember) owns(partition int32) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.assigned[partition]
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

// Close commits the marked messages and leaves the group, so its partitions go to the other
// members at once. A message not marked Done is read again by whichever member gets its partition.
func (m *GroupMember) Close() {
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
	m.assignments++
	m.identity = nil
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
