package kafka

import (
	"bytes"
	"context"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
)

// syncBuffer is a bytes.Buffer safe to write from franz-go's goroutines.
type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

// captureLog sends the default logger to a buffer until the test ends.
func captureLog(t *testing.T) *syncBuffer {
	t.Helper()
	buf := &syncBuffer{}
	old := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(buf, &slog.HandlerOptions{Level: slog.LevelDebug})))
	t.Cleanup(func() { slog.SetDefault(old) })
	return buf
}

// franz-go logs nothing unless it is given a logger. Every client is built with clientOpts, which
// gives it one, so a broker it can't reach shows in the log, not only in the error a caller may or
// may not log.
func TestClientLogger_BrokerFailuresAreLogged(t *testing.T) {
	buf := captureLog(t)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	_, err := Identify(ctx, Config{Brokers: []string{"127.0.0.1:1"}}, "t")
	require.Error(t, err)
	require.Eventually(t, func() bool {
		out := buf.String()
		return strings.Contains(out, "level=WARN") && strings.Contains(out, "component=kafka-client") &&
			strings.Contains(out, "unable to open connection to broker")
	}, 5*time.Second, 50*time.Millisecond, "got log:\n%s", buf.String())
}

// The level filters franz-go's lines: at error, a broker it can't reach (a warning) isn't logged.
func TestClientLogger_Level(t *testing.T) {
	require.Equal(t, "WARN", (Config{}).clientLogLevel().String(), "unset is warn")

	buf := captureLog(t)
	l := clientLogger{level: slog.LevelError}
	require.Equal(t, "ERROR", l.Level().String())
	l.Log(l.Level()+1, "a warning")
	l.Log(l.Level(), "an error")
	require.NotContains(t, buf.String(), "a warning")
	require.Contains(t, buf.String(), "Kafka client: an error")
}

// The member logs partitions it is given, and keeps them for the Inbound Connector's status line.
func TestGroupMember_LogsAssignedPartitions(t *testing.T) {
	buf := captureLog(t)
	cfg := newCluster(t)
	m := newMember(t, cfg, "g")
	produce(t, cfg, 1, "one")
	require.NoError(t, m.Commit(context.Background(), next(t, m)))
	require.Equal(t, []int32{0, 1, 2}, m.Partitions())
	require.Contains(t, buf.String(), "The consumer group gave this Inbound Connector partitions")
}

// Lost partitions, such as after Kafka was unreachable, are a warning; revoked ones aren't.
func TestGroupMember_LostPartitionsAreAWarning(t *testing.T) {
	buf := captureLog(t)
	m := &GroupMember{topic: "t", assigned: map[int32]bool{}}
	m.assign(map[string][]int32{"t": {2, 0, 1}})
	require.Equal(t, []int32{0, 1, 2}, m.Partitions())
	m.unassign(map[string][]int32{"t": {1}}, false)
	m.unassign(map[string][]int32{"t": {0}}, true)
	require.Equal(t, []int32{2}, m.Partitions())
	out := buf.String()
	require.Contains(t, out, `level=INFO msg="The consumer group took partitions`)
	require.Contains(t, out, `level=WARN msg="This Inbound Connector lost partitions`)
}

// The member's first commit, of the starts it chose, succeeds; franz-go's "were we kicked from the
// group?" warning about it was misleading on every first start, so it isn't logged.
func TestGroupMember_FirstStartDoesNotWarnOfBeingKicked(t *testing.T) {
	buf := captureLog(t)
	cfg := newCluster(t)
	produce(t, cfg, 0, "one")
	m := newMember(t, cfg, "g")
	require.NoError(t, m.Commit(context.Background(), next(t, m)))
	require.Contains(t, buf.String(), "The consumer group gave this Inbound Connector partitions")
	require.NotContains(t, buf.String(), "kicked")
}

// A committed offset no longer in the log, here past the end as when the topic was created again,
// is a warning saying where the member starts instead and, from newest, about how many messages
// that skips.
func TestGroupMember_CommittedOffsetGoneIsAWarning(t *testing.T) {
	buf := captureLog(t)
	cfg := newCluster(t)
	produce(t, cfg, 0, "a", "b")
	cl, err := kgo.NewClient(cfg.clientOpts()...)
	require.NoError(t, err)
	var offsets kadm.Offsets
	offsets.AddOffset(testTopic, 0, 100, -1)
	resp, err := kadm.NewClient(cl).CommitOffsets(context.Background(), "g", offsets)
	cl.Close()
	require.NoError(t, err)
	require.NoError(t, resp.Error())

	m := newMemberFrom(t, cfg, "g", StartFromNewest)
	join(t, m)
	require.Regexp(t, `level=WARN msg="The consumer group's committed offset is no longer in the partition.*" `+
		`topic=events partition=0 committed=100 oldest=0 end=2 startFrom=newest startingAt=2 skippingAbout=2`, buf.String())
	require.Equal(t, 1, strings.Count(buf.String(), "committed offset is no longer"), "only partition 0's is gone")
}
