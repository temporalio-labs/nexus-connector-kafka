package kafka

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kfake"
	"github.com/twmb/franz-go/pkg/kgo"
)

const testTopic = "events"

// newCluster starts an in-memory Kafka cluster with a three-partition topic.
func newCluster(t *testing.T) Config {
	t.Helper()
	c, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(3, testTopic))
	require.NoError(t, err)
	t.Cleanup(c.Close)
	return Config{Brokers: c.ListenAddrs()}
}

// produce writes values to one partition.
func produce(t *testing.T, cfg Config, partition int32, values ...string) {
	t.Helper()
	require.NoError(t, write(cfg, partition, values...))
}

// produceAfter writes values to one partition after delay, while the test goes on. The test fails
// if the write does.
func produceAfter(t *testing.T, cfg Config, delay time.Duration, partition int32, values ...string) {
	t.Helper()
	errs := make(chan error, 1)
	time.AfterFunc(delay, func() { errs <- write(cfg, partition, values...) })
	t.Cleanup(func() { require.NoError(t, <-errs) })
}

func write(cfg Config, partition int32, values ...string) error {
	return writeAt(cfg, partition, time.Time{}, values...)
}

// produceAt writes values to one partition with the timestamp at, so a test can order messages
// across partitions without waiting for the clock.
func produceAt(t *testing.T, cfg Config, partition int32, at time.Time, values ...string) {
	t.Helper()
	require.NoError(t, writeAt(cfg, partition, at, values...))
}

// writeAt writes values to one partition. A zero at lets the client stamp each record with the
// time it is produced.
func writeAt(cfg Config, partition int32, at time.Time, values ...string) error {
	cl, err := kgo.NewClient(cfg.clientOpts(kgo.RecordPartitioner(kgo.ManualPartitioner()))...)
	if err != nil {
		return err
	}
	defer cl.Close()
	recs := make([]*kgo.Record, len(values))
	for i, v := range values {
		recs[i] = &kgo.Record{Topic: testTopic, Partition: partition, Value: []byte(v), Timestamp: at}
	}
	return cl.ProduceSync(context.Background(), recs...).FirstErr()
}

func TestStartOffset(t *testing.T) {
	for _, tc := range []struct {
		name      string
		committed int64
		known     bool
		startFrom StartFrom
		want      int64
	}{
		{"committed, in the log", 5, true, StartFromOldest, 5},
		{"committed, in the log, newest", 5, true, StartFromNewest, 5},
		{"committed at the end", 10, true, StartFromOldest, 10},
		{"none, oldest", 0, false, StartFromOldest, 2},
		{"none, newest", 0, false, StartFromNewest, 10},
		{"removed by retention", 1, true, StartFromOldest, 2},
		{"past the end", 11, true, StartFromOldest, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, startOffset(tc.committed, tc.known, 2, 10, tc.startFrom, false))
		})
	}
	// Once the group has commits on the topic, a partition with none was added since: it starts at
	// oldest even with newest. One whose commit is gone still starts where startFrom says.
	require.Equal(t, int64(2), startOffset(0, false, 2, 10, StartFromNewest, true))
	require.Equal(t, int64(10), startOffset(1, true, 2, 10, StartFromNewest, true))
	require.Equal(t, int64(5), startOffset(5, true, 2, 10, StartFromNewest, true))
}

func newMember(t *testing.T, cfg Config, group string) *GroupMember {
	t.Helper()
	return newMemberFrom(t, cfg, group, StartFromOldest)
}

func newMemberFrom(t *testing.T, cfg Config, group string, startFrom StartFrom) *GroupMember {
	t.Helper()
	m, err := NewGroupMember(cfg, testTopic, group, startFrom)
	require.NoError(t, err)
	t.Cleanup(m.Close)
	return m
}

// next reads the next message, failing the test if none comes within 30 seconds.
func next(t *testing.T, m *GroupMember) Message {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	msg, err := m.Next(ctx)
	require.NoError(t, err)
	require.False(t, msg.Empty(), "no rebalance is waiting")
	return msg
}

// join makes m join the group and settle where it starts: Next joins the group as it polls, and
// waits here for a message that doesn't come.
func join(t *testing.T, m *GroupMember) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	msg, err := m.Next(ctx)
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.True(t, msg.Empty())
}

// keepReading reads and commits m's messages in the background until the test ends, so m takes
// part in the group's rebalances.
func keepReading(t *testing.T, m *GroupMember) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	t.Cleanup(func() { cancel(); <-done })
	go func() {
		defer close(done)
		for {
			msg, err := m.Next(ctx)
			if err != nil {
				return
			}
			_ = m.Commit(ctx, msg)
		}
	}()
}

// Next waits for a message and returns as soon as one arrives.
func TestGroupMember_WaitsForAMessage(t *testing.T) {
	cfg := newCluster(t)
	m := newMember(t, cfg, "g")

	produceAfter(t, cfg, 300*time.Millisecond, 1, "first")
	msg := next(t, m)
	require.Equal(t, "first", string(msg.Record.Value))
	require.EqualValues(t, 1, msg.Record.Partition)
}

// Next returns one message at a time, in offset order.
func TestGroupMember_OneMessageAtATimeInOffsetOrder(t *testing.T) {
	cfg := newCluster(t)
	produce(t, cfg, 0, "m0", "m1", "m2", "m3")
	m := newMember(t, cfg, "g")

	for i := range 4 {
		msg := next(t, m)
		require.Equal(t, fmt.Sprintf("m%d", i), string(msg.Record.Value))
		require.Equal(t, testTopic, msg.Record.Topic)
		require.EqualValues(t, 0, msg.Record.Partition)
		require.EqualValues(t, i, msg.Record.Offset)
		require.NoError(t, m.Commit(context.Background(), msg))
	}
}

// Committed messages aren't read again by the group; an uncommitted one is, by the next member.
func TestGroupMember_CommitIsWhereTheGroupResumes(t *testing.T) {
	cfg := newCluster(t)
	produce(t, cfg, 0, "m0", "m1", "m2", "m3")

	first := newMember(t, cfg, "g")
	for _, want := range []string{"m0", "m1"} {
		msg := next(t, first)
		require.Equal(t, want, string(msg.Record.Value))
		require.NoError(t, first.Commit(context.Background(), msg))
	}
	msg := next(t, first)
	require.Equal(t, "m2", string(msg.Record.Value))
	first.Close() // without committing m2

	second := newMember(t, cfg, "g")
	msg = next(t, second)
	require.Equal(t, "m2", string(msg.Record.Value))
	require.NoError(t, second.Commit(context.Background(), msg))
	require.Equal(t, "m3", string(next(t, second).Record.Value))
}

func TestGroupMember_StartFromNewest(t *testing.T) {
	cfg := newCluster(t)
	produce(t, cfg, 0, "old")
	m := newMemberFrom(t, cfg, "g", StartFromNewest)

	join(t, m)
	produce(t, cfg, 0, "new")
	require.Equal(t, "new", string(next(t, m).Record.Value))
}

// A message released before the group ever committed survives a handoff, even starting from
// newest: the member commits the start it chose before consuming, so the next member starts there
// too rather than at the end, past the released message.
func TestGroupMember_ReleasedFirstMessageSurvivesAHandoff(t *testing.T) {
	cfg := newCluster(t)
	first, err := NewGroupMember(cfg, testTopic, "g", StartFromNewest)
	require.NoError(t, err)
	join(t, first) // joins at the end

	produce(t, cfg, 0, "must-survive")
	msg := next(t, first)
	require.Equal(t, "must-survive", string(msg.Record.Value))
	first.Release(msg)
	first.Close()

	again := next(t, newMember(t, cfg, "g"))
	require.Equal(t, "must-survive", string(again.Record.Value))
	require.Equal(t, msg.Record.Offset, again.Record.Offset)
}

// A released message is read again: its partition is rewound to it.
func TestGroupMember_ReleaseReadsTheMessageAgain(t *testing.T) {
	cfg := newCluster(t)
	produce(t, cfg, 0, "m0", "m1")
	m := newMember(t, cfg, "g")

	msg := next(t, m)
	require.Equal(t, "m0", string(msg.Record.Value))
	m.Release(msg)
	again := next(t, m)
	require.Equal(t, msg.Record, again.Record)
	require.NoError(t, m.Commit(context.Background(), again))
	require.Equal(t, "m1", string(next(t, m).Record.Value))
}

// When another member joins while a message is out, RebalanceWanted says so; and a Next waiting
// for a message returns an empty Message at once.
func TestGroupMember_RebalanceWanted(t *testing.T) {
	cfg := newCluster(t)
	produce(t, cfg, 0, "m0")
	first := newMember(t, cfg, "g")
	msg := next(t, first)

	keepReading(t, newMember(t, cfg, "g")) // polling is what joins the group
	select {
	case <-first.RebalanceWanted():
	case <-time.After(30 * time.Second):
		t.Fatal("no rebalance wanted")
	}
	require.NoError(t, first.Commit(context.Background(), msg))

	start := time.Now()
	keepReading(t, newMember(t, cfg, "g"))
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	empty, err := first.Next(ctx)
	require.NoError(t, err)
	require.True(t, empty.Empty(), "no message is left to read")
	require.Less(t, time.Since(start), time.Minute, "returned when the rebalance was wanted")
	require.NoError(t, first.Commit(context.Background(), empty))
}

// A tombstone (a null value) and an empty value stay apart, through a read and into a dead letter.
func TestTombstone(t *testing.T) {
	cfg := newCluster(t)
	cl, err := kgo.NewClient(cfg.clientOpts(kgo.RecordPartitioner(kgo.ManualPartitioner()))...)
	require.NoError(t, err)
	defer cl.Close()
	require.NoError(t, cl.ProduceSync(context.Background(),
		&kgo.Record{Topic: testTopic, Key: []byte("k"), Value: nil},
		&kgo.Record{Topic: testTopic, Key: []byte("k"), Value: []byte{}},
	).FirstErr())

	m := newMember(t, cfg, "g")
	first := next(t, m)
	require.NoError(t, m.Commit(context.Background(), first))
	tombstone, empty := first.Record, next(t, m).Record
	require.True(t, tombstone.Tombstone)
	require.False(t, empty.Tombstone)
	require.Nil(t, DeadLetter("dl", tombstone, "g", errors.New("x")).Value)
	require.NotNil(t, DeadLetter("dl", empty, "g", errors.New("x")).Value)
}

// Errors franz-go reports only to inform, and context errors, don't end a read; others do.
func TestFetchErrors(t *testing.T) {
	fetches := func(err error) kgo.Fetches {
		return kgo.Fetches{{Topics: []kgo.FetchTopic{{Topic: testTopic, Partitions: []kgo.FetchPartition{{Partition: 0, Err: err}}}}}}
	}
	require.NoError(t, fetchErrors(fetches(nil)))
	require.NoError(t, fetchErrors(fetches(context.DeadlineExceeded)))
	require.NoError(t, fetchErrors(fetches(&kgo.ErrDataLoss{Topic: testTopic})))
	require.NoError(t, fetchErrors(fetches(&kgo.ErrGroupSession{Err: errors.New("kicked")})))
	require.ErrorContains(t, fetchErrors(fetches(errors.New("corrupt batch"))), "corrupt batch")
}

// WaitForTopics reports each failed attempt, naming the topics it can't see yet, and keeps trying:
// here until the missing topic exists. It gives up only when its context ends.
func TestWaitForTopics(t *testing.T) {
	c, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(1, "present"))
	require.NoError(t, err)
	t.Cleanup(c.Close)
	cfg := Config{Brokers: c.ListenAddrs()}

	var mu sync.Mutex
	var failures []error
	var missing [][]string
	created := make(chan struct{})
	result := make(chan error, 1)
	go func() {
		_, err := WaitForTopics(context.Background(), cfg, []string{"present", testTopic}, 10*time.Millisecond, time.Second,
			func(_ int, m []string, err error) {
				mu.Lock()
				defer mu.Unlock()
				failures = append(failures, err)
				missing = append(missing, m)
				if len(failures) == 2 {
					close(created)
				}
			})
		result <- err
	}()
	select {
	case <-created:
	case <-time.After(30 * time.Second):
		t.Fatal("no failed attempts reported")
	}
	cl, err := kgo.NewClient(cfg.clientOpts()...)
	require.NoError(t, err)
	defer cl.Close()
	_, err = kadm.NewClient(cl).CreateTopic(context.Background(), 1, 1, nil, testTopic)
	require.NoError(t, err)
	require.NoError(t, <-result)
	mu.Lock()
	defer mu.Unlock()
	require.ErrorContains(t, failures[0], "UNKNOWN_TOPIC_OR_PARTITION")
	require.Equal(t, []string{testTopic}, missing[0], "only the missing topic is named")

	// Nothing listening: it fails each attempt until its context ends.
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	attempts := 0
	_, err = WaitForTopics(ctx, Config{Brokers: []string{"127.0.0.1:1"}}, []string{testTopic}, 10*time.Millisecond, time.Second,
		func(int, []string, error) { attempts++ })
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Positive(t, attempts)
}

// A topic Kafka marks internal is refused at once, not waited for.
func TestWaitForTopics_InternalTopicRefused(t *testing.T) {
	c, err := kfake.NewCluster(kfake.NumBrokers(1), kfake.SeedTopics(1, testTopic))
	require.NoError(t, err)
	t.Cleanup(c.Close)
	cfg := Config{Brokers: c.ListenAddrs()}
	cl, err := kgo.NewClient(cfg.clientOpts()...)
	require.NoError(t, err)
	defer cl.Close()
	internal := "true"
	_, err = kadm.NewClient(cl).CreateTopic(context.Background(), 1, 1, map[string]*string{"kfake.is_internal": &internal}, "internal-one")
	require.NoError(t, err)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	attempts := 0
	_, err = WaitForTopics(ctx, cfg, []string{testTopic, "internal-one"}, 10*time.Millisecond, time.Second,
		func(int, []string, error) { attempts++ })
	require.ErrorIs(t, err, ErrInternalTopic)
	require.ErrorContains(t, err, `topic "internal-one" is a topic Kafka keeps for itself`)
	require.Zero(t, attempts, "refused at once, not retried")

	id, err := Identify(ctx, cfg, "internal-one")
	require.NoError(t, err)
	require.True(t, id.Internal)
}

func TestToKafkaRecord(t *testing.T) {
	r := ToKafkaRecord(testTopic, []byte("k"), []byte("v"), []kgo.RecordHeader{{Key: "a", Value: []byte("1")}},
		kgo.RecordHeader{Key: "dedupe-id", Value: []byte("x")})
	require.Equal(t, testTopic, r.Topic)
	require.Equal(t, "k", string(r.Key))
	require.Equal(t, "v", string(r.Value))
	require.Equal(t, []kgo.RecordHeader{{Key: "a", Value: []byte("1")}, {Key: "dedupe-id", Value: []byte("x")}}, r.Headers)
}

// An attempt asks for every topic in one request, so a broker that never answers costs one wait per
// attempt, not one per topic. kgo's dial ignores the request's context and waits its own 10-second
// dial timeout, so the attempt timeout doesn't bound it: asking topic by topic, two topics took 20
// seconds before the first warning.
func TestWaitForTopics_OneRequestPerAttempt(t *testing.T) {
	if testing.Short() {
		t.Skip("waits out kgo's 10-second dial timeout")
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	t.Cleanup(func() { _ = ln.Close() })
	go func() { // accept and never answer
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			t.Cleanup(func() { _ = conn.Close() })
		}
	}()
	topics := []string{"t0", "t1"}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	first := make(chan []string, 1)
	start := time.Now()
	go func() {
		_, _ = WaitForTopics(ctx, Config{Brokers: []string{ln.Addr().String()}}, topics, time.Hour, time.Second,
			func(_ int, missing []string, _ error) {
				select {
				case first <- missing:
				default:
				}
				cancel()
			})
	}()
	select {
	case missing := <-first:
		require.Less(t, time.Since(start), 15*time.Second, "one attempt waited once per topic")
		require.Equal(t, topics, missing)
	case <-time.After(30 * time.Second):
		t.Fatal("no attempt finished")
	}
}

// When Kafka can't be reached, every topic fails the same way: the warning gives the cause once.
func TestWaitForTopics_UnreachableReportedOnce(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var got error
	_, _ = WaitForTopics(ctx, Config{Brokers: []string{"127.0.0.1:1"}}, []string{"a", "b", "c"}, time.Hour, time.Second,
		func(_ int, missing []string, err error) {
			got = err
			require.Equal(t, []string{"a", "b", "c"}, missing)
			cancel()
		})
	require.Error(t, got)
	require.Equal(t, 1, strings.Count(got.Error(), "describe topics:"), got.Error())
}

// An empty request would ask Kafka for every topic, so an empty list or topic is refused.
func TestWaitForTopics_EmptyRefused(t *testing.T) {
	_, err := WaitForTopics(context.Background(), Config{Brokers: []string{"127.0.0.1:1"}}, nil, time.Hour, time.Second, nil)
	require.EqualError(t, err, "no topics to wait for")
	_, err = WaitForTopics(context.Background(), Config{Brokers: []string{"127.0.0.1:1"}}, []string{"a", ""}, time.Hour, time.Second, nil)
	require.EqualError(t, err, "a topic to wait for is empty")
}

// With newest, a partition added to the topic while the group runs starts at its oldest message,
// not its end: newest is for the group's first start only, so the messages written to the new
// partition before the group noticed it aren't skipped.
func TestGroupMember_NewestReadsAPartitionAddedWhileRunning(t *testing.T) {
	cfg := newCluster(t)
	produce(t, cfg, 0, "before the first start")
	m := newMemberFrom(t, cfg, "g", StartFromNewest)
	join(t, m)

	cl, err := kgo.NewClient(cfg.clientOpts()...)
	require.NoError(t, err)
	resp, err := kadm.NewClient(cl).CreatePartitions(context.Background(), 1, testTopic)
	cl.Close()
	require.NoError(t, err)
	require.NoError(t, resp[testTopic].Err)
	produce(t, cfg, 3, "early")
	m.client.ForceMetadataRefresh()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	for {
		msg, err := m.Next(ctx)
		require.NoError(t, err, "the new partition's message never came")
		if msg.Empty() {
			require.NoError(t, m.Commit(ctx, msg)) // let the rebalance go ahead
			continue
		}
		require.Equal(t, "early", string(msg.Record.Value))
		require.EqualValues(t, 3, msg.Record.Partition)
		return
	}
}
