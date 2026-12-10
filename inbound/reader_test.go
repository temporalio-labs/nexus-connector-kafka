package main

import (
	"context"
	crand "crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/temporalio/nexus-connector-kafka/clients/go/kafkaapi"
	"github.com/temporalio/nexus-connector-kafka/kafka"
	"github.com/temporalio/nexus-connector-kafka/nexus-connector-shared/nexussend"
	"github.com/temporalio/nexus-connector-kafka/nexus-connector-shared/settings"
	"github.com/temporalio/nexus-connector-kafka/setup"
	"github.com/temporalio/nexus-connector-kafka/test/testenv"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.temporal.io/sdk/client"
)

// fakeStarter records each start. fail, if set, decides an attempt's error.
type fakeStarter struct {
	mu        sync.Mutex
	started   []string                // each start's input's value (text, or valueBytes's bytes), in start order
	inputs    []kafkaapi.ReceiveInput // each start's input, in start order
	ids       []string                // each start's operation ID
	summaries []string                // each start's summary
	attempts  map[string]int
	fail      func(value string, attempt int) error
	notify    chan struct{}
}

func newFakeStarter() *fakeStarter {
	return &fakeStarter{attempts: map[string]int{}, notify: make(chan struct{}, 1000)}
}

func (f *fakeStarter) Send(_ context.Context, op nexussend.Operation) error {
	id, in := op.ID, op.Input.(kafkaapi.ReceiveInput) // the input is the message's value, nothing else
	value := string(in.ValueBytes)
	if in.Value != nil {
		value = *in.Value
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.attempts[id]++
	if f.fail != nil {
		if err := f.fail(value, f.attempts[id]); err != nil {
			return err
		}
	}
	f.started = append(f.started, value)
	f.inputs = append(f.inputs, in)
	f.ids = append(f.ids, id)
	f.summaries = append(f.summaries, op.Summary)
	f.notify <- struct{}{}
	return nil
}

func (f *fakeStarter) values() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.started)
}

// at is where a test message was produced, from its value: the partition from its first letter
// (a, b, c, or m for 0) and the offset from its last digit.
func at(value string) (partition, offset int64) {
	if value[0] != 'm' {
		partition = int64(value[0] - 'a')
	}
	return partition, int64(value[len(value)-1] - '0')
}

// waitFor waits until operations have started for n records.
func (f *fakeStarter) waitFor(t *testing.T, n int) {
	t.Helper()
	deadline := time.After(30 * time.Second)
	for {
		f.mu.Lock()
		got := len(f.started)
		f.mu.Unlock()
		if got >= n {
			return
		}
		select {
		case <-f.notify:
		case <-deadline:
			t.Fatalf("started %d of %d operations: %v", got, n, f.values())
		}
	}
}

func produce(t *testing.T, cfg kafka.Config, partition int32, values ...string) {
	t.Helper()
	produceTo(t, cfg, testenv.Topic, partition, values...)
}

func produceTo(t *testing.T, cfg kafka.Config, topic string, partition int32, values ...string) {
	t.Helper()
	cl, err := kgo.NewClient(kgo.SeedBrokers(cfg.Brokers...), kgo.RecordPartitioner(kgo.ManualPartitioner()))
	require.NoError(t, err)
	defer cl.Close()
	for _, v := range values {
		require.NoError(t, cl.ProduceSync(context.Background(), &kgo.Record{Topic: topic, Partition: partition, Value: []byte(v)}).FirstErr())
	}
}

// produceRecords writes records as they are to the test topic's partition 0.
func produceRecords(t *testing.T, cfg kafka.Config, recs ...*kgo.Record) {
	t.Helper()
	cl, err := kgo.NewClient(kgo.SeedBrokers(cfg.Brokers...), kgo.RecordPartitioner(kgo.ManualPartitioner()))
	require.NoError(t, err)
	defer cl.Close()
	for _, r := range recs {
		r.Topic = testenv.Topic
		require.NoError(t, cl.ProduceSync(context.Background(), r).FirstErr())
	}
}

// deadLetters reads the dead-letter topic until it has n records.
func deadLetters(t *testing.T, cfg kafka.Config, n int) []*kgo.Record {
	t.Helper()
	cl, err := kgo.NewClient(kgo.SeedBrokers(cfg.Brokers...), kgo.ConsumeTopics(testenv.DeadLetterTopic), kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()))
	require.NoError(t, err)
	defer cl.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 6*time.Second)
	defer cancel()
	var out []*kgo.Record
	for ctx.Err() == nil {
		out = append(out, cl.PollFetches(ctx).Records()...)
		if len(out) >= n {
			break
		}
	}
	return out
}

// running is an Inbound Connector running in the background.
type running struct {
	stop func()
	done chan error
}

// startInbound starts an Inbound Connector for group with starter, retrying as the real one does,
// and stops it when the test ends. options, if any, change the Inbound Connector before it starts.
func startInbound(t *testing.T, cfg kafka.Config, group string, starter nexussend.Sender, options ...func(*reader)) running {
	t.Helper()
	member, err := kafka.NewGroupMember(cfg, testenv.Topic, group, kafka.StartFromOldest)
	require.NoError(t, err)
	writer, err := kafka.NewWriter(cfg)
	require.NoError(t, err)
	rd := &reader{
		member:          member,
		sender:          nexussend.NewRetrying(starter, func(int) time.Duration { return 10 * time.Millisecond }, slog.Default()),
		deadLetters:     writer,
		identify:        member.Identity,
		topic:           testenv.Topic,
		group:           group,
		deadLetterTopic: testenv.DeadLetterTopic,
		logger:          slog.Default(),
		retryDelay:      func(int) time.Duration { return 10 * time.Millisecond },
	}
	for _, option := range options {
		option(rd)
	}
	ctx, cancel := context.WithCancel(context.Background())
	r := running{done: make(chan error, 1)}
	go func() { r.done <- rd.run(ctx) }()
	var once sync.Once
	r.stop = func() {
		once.Do(func() {
			cancel()
			require.NoError(t, <-r.done)
			member.Close()
			writer.Close()
		})
	}
	t.Cleanup(r.stop)
	return r
}

// source is the Inbound Connector's source key for group, as main works it out.
func source(t *testing.T, cfg kafka.Config, group string) string {
	t.Helper()
	id, err := kafka.Identify(context.Background(), cfg, testenv.Topic)
	require.NoError(t, err)
	return sourceKey(id, testenv.Topic, group)
}

// opID is the operation ID for group "g" and the message at partition and offset, which must exist.
func opID(t *testing.T, cfg kafka.Config, partition, offset int64) string {
	t.Helper()
	return operationID(source(t, cfg, "g"), recordAt(t, cfg, partition, offset))
}

// recordAt reads the test topic's message at partition and offset, with its timestamp as the
// Inbound Connector reads it.
func recordAt(t *testing.T, cfg kafka.Config, partition, offset int64) kafka.Record {
	t.Helper()
	cl, err := kgo.NewClient(kgo.SeedBrokers(cfg.Brokers...), kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{
		testenv.Topic: {int32(partition): kgo.NewOffset().At(offset)},
	}))
	require.NoError(t, err)
	defer cl.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	for ctx.Err() == nil {
		if recs := cl.PollRecords(ctx, 1).Records(); len(recs) > 0 {
			r := recs[0]
			return kafka.Record{Topic: r.Topic, Partition: int64(r.Partition), Offset: r.Offset, Timestamp: r.Timestamp.UTC().Format(time.RFC3339Nano)}
		}
	}
	t.Fatalf("no message at partition %d offset %d", partition, offset)
	return kafka.Record{}
}

// Each message is its own operation, with the ID kafka-<source>-<partition>-<offset>-<timestamp> and a summary
// saying where it came from, and within a partition messages start in order.
func TestInbound_OneOperationPerMessageInOrder(t *testing.T) {
	cfg := testenv.Kafka(t)
	produce(t, cfg, 0, "a0", "a1", "a2", "a3")
	produce(t, cfg, 1, "b0", "b1")
	starter := newFakeStarter()
	startInbound(t, cfg, "g", starter)
	starter.waitFor(t, 6)

	var a, b []string
	for _, v := range starter.values() {
		if strings.HasPrefix(v, "a") {
			a = append(a, v)
		} else {
			b = append(b, v)
		}
	}
	require.Equal(t, []string{"a0", "a1", "a2", "a3"}, a)
	require.Equal(t, []string{"b0", "b1"}, b)
	starter.mu.Lock()
	defer starter.mu.Unlock()
	require.Len(t, starter.ids, 6, "one operation per message")
	for i, v := range starter.started {
		partition, offset := at(v)
		require.Equal(t, opID(t, cfg, partition, offset), starter.ids[i], v)
		require.Equal(t, fmt.Sprintf("Kafka %s/%d/%d", testenv.Topic, partition, offset), starter.summaries[i])
	}
	require.Contains(t, starter.ids, opID(t, cfg, 0, 3))
	require.Contains(t, starter.ids, opID(t, cfg, 1, 1))
}

// A delivered message is committed: an Inbound Connector started later for the group delivers only
// new messages.
func TestInbound_RestartDoesNotRedeliver(t *testing.T) {
	cfg := testenv.Kafka(t)
	produce(t, cfg, 0, "m0", "m1")
	first := newFakeStarter()
	r := startInbound(t, cfg, "g", first)
	first.waitFor(t, 2)
	r.stop()

	produce(t, cfg, 0, "m2")
	second := newFakeStarter()
	startInbound(t, cfg, "g", second)
	second.waitFor(t, 1)
	// Anything redelivered would arrive with m2.
	require.Never(t, func() bool { return len(second.values()) > 1 }, time.Second, 50*time.Millisecond)
	require.Equal(t, []string{"m2"}, second.values())
}

// An Inbound Connector reads one message at a time: while the first can't be delivered, the next
// isn't tried. Stopped then, it commits nothing, so the next one delivers that message again, with
// the same operation ID, so the operation already started matches.
func TestInbound_UncommittedMessageIsDeliveredAgainWithTheSameID(t *testing.T) {
	cfg := testenv.Kafka(t)
	produce(t, cfg, 0, "m0", "m1", "m2")
	stuck := newFakeStarter()
	stuck.fail = func(string, int) error { return errors.New("unavailable") }
	r := startInbound(t, cfg, "g", stuck)
	id := opID(t, cfg, 0, 0)
	require.Eventually(t, func() bool {
		stuck.mu.Lock()
		defer stuck.mu.Unlock()
		return stuck.attempts[id] > 1
	}, 30*time.Second, 10*time.Millisecond)
	r.stop()
	stuck.mu.Lock()
	require.Len(t, stuck.attempts, 1, "only the first message was tried: %v", stuck.attempts)
	stuck.mu.Unlock()

	again := newFakeStarter()
	startInbound(t, cfg, "g", again)
	again.waitFor(t, 3)
	require.Equal(t, []string{"m0", "m1", "m2"}, again.values())
	require.Equal(t, []string{opID(t, cfg, 0, 0), opID(t, cfg, 0, 1), opID(t, cfg, 0, 2)}, again.ids)
}

// A message that can't be delivered doesn't hold up a rebalance: when another Inbound Connector
// joins the group, the stuck one releases its message without committing it, so the partitions it
// hands over are delivered by the newcomer and the ones it keeps are delivered again, not skipped.
// The released message is delivered with the operation ID it was first tried with.
func TestInbound_StuckMessageDoesNotBlockARebalance(t *testing.T) {
	cfg := testenv.Kafka(t)
	produce(t, cfg, 0, "a0", "a1")
	produce(t, cfg, 1, "b0", "b1")
	produce(t, cfg, 2, "c0", "c1")
	var down atomic.Bool
	down.Store(true)
	stuck := newFakeStarter()
	stuck.fail = func(string, int) error {
		if down.Load() {
			return errors.New("unavailable")
		}
		return nil
	}
	startInbound(t, cfg, "g", stuck)
	require.Eventually(t, func() bool {
		stuck.mu.Lock()
		defer stuck.mu.Unlock()
		return len(stuck.attempts) > 0
	}, 30*time.Second, 10*time.Millisecond, "the first Inbound Connector has a message")

	newcomer := newFakeStarter()
	startInbound(t, cfg, "g", newcomer)
	// Kafka's default rebalance timeout is a minute; a blocked rebalance would take that long.
	newcomer.waitFor(t, 2)

	down.Store(false)
	require.Eventually(t, func() bool {
		got := append(stuck.values(), newcomer.values()...)
		for _, v := range []string{"a0", "a1", "b0", "b1", "c0", "c1"} {
			if !slices.Contains(got, v) {
				return false
			}
		}
		return true
	}, 30*time.Second, 50*time.Millisecond, "every message is delivered by one Inbound Connector or the other")

	// Every operation is named by its message, whichever Inbound Connector started it; so the
	// message the stuck one first tried, released and read again, kept its ID.
	var ids []string
	for _, f := range []*fakeStarter{stuck, newcomer} {
		f.mu.Lock()
		for i, v := range f.started {
			partition, offset := at(v)
			require.Equal(t, opID(t, cfg, partition, offset), f.ids[i])
		}
		ids = append(ids, f.ids...)
		f.mu.Unlock()
	}
	stuck.mu.Lock()
	defer stuck.mu.Unlock()
	for id := range stuck.attempts {
		require.Contains(t, ids, id, "a message tried while stuck was started with the same ID")
	}
}

// Errors other than an undeliverable message are retried until the start succeeds.
func TestInbound_RetriesUntilStarted(t *testing.T) {
	cfg := testenv.Kafka(t)
	produce(t, cfg, 0, "m0")
	starter := newFakeStarter()
	starter.fail = func(_ string, attempt int) error {
		if attempt < 3 {
			return errors.New("unavailable")
		}
		return nil
	}
	startInbound(t, cfg, "g", starter)
	starter.waitFor(t, 1)
	require.Equal(t, 3, starter.attempts[opID(t, cfg, 0, 0)])
}

// Messages the server refuses go to the dead-letter topic, with headers saying where each came
// from and why, and the stream carries on and commits past them.
func TestInbound_UndeliverableGoesToTheDeadLetterTopic(t *testing.T) {
	cfg := testenv.Kafka(t)
	produce(t, cfg, 0, "bad0", "bad1")
	produce(t, cfg, 1, "good")
	starter := newFakeStarter()
	starter.fail = func(value string, _ int) error {
		if strings.HasPrefix(value, "bad") {
			return fmt.Errorf("%w: input exceeds size limit", nexussend.ErrTooLarge)
		}
		return nil
	}
	r := startInbound(t, cfg, "g", starter)
	starter.waitFor(t, 1)
	require.Equal(t, []string{"good"}, starter.values())

	dls := deadLetters(t, cfg, 2)
	require.Len(t, dls, 2)
	starter.mu.Lock()
	require.Equal(t, 1, starter.attempts[opID(t, cfg, 0, 0)], "an undeliverable message isn't retried")
	require.Equal(t, 1, starter.attempts[opID(t, cfg, 0, 1)], "an undeliverable message isn't retried")
	starter.mu.Unlock()
	for i, dl := range dls {
		require.Equal(t, fmt.Sprintf("bad%d", i), string(dl.Value))
		headers := map[string]string{}
		for _, h := range dl.Headers {
			headers[h.Key] = string(h.Value)
		}
		require.Equal(t, fmt.Sprintf("%s/0/%d", testenv.Topic, i), headers[kafka.DeadLetterSourceHeader])
		require.Equal(t, "g", headers[kafka.DeadLetterGroupHeader])
		require.Contains(t, headers[kafka.DeadLetterReasonHeader], "input exceeds size limit")
	}

	r.stop()
	produce(t, cfg, 0, "after")
	next := newFakeStarter()
	startInbound(t, cfg, "g", next)
	next.waitFor(t, 1)
	require.Equal(t, []string{"after"}, next.values(), "the dead-lettered messages were committed past")
}

// The operation's input is exactly {value}, the message's value as a string: no key, headers or Kafka
// metadata. A tombstone (null value) and an empty value are both sent as "".
func TestInbound_InputIsTheValueAsAString(t *testing.T) {
	cfg := testenv.Kafka(t)
	produceRecords(t, cfg,
		&kgo.Record{Key: []byte("k"), Value: []byte(`{"id": 1, "name": "Zoë"}`), Headers: []kgo.RecordHeader{{Key: "h", Value: []byte("x")}}},
		&kgo.Record{Key: []byte("deleted")}, // a tombstone
		&kgo.Record{Value: []byte{}},
	)
	starter := newFakeStarter()
	startInbound(t, cfg, "g", starter)
	starter.waitFor(t, 3)
	empty := ""
	zoe := `{"id": 1, "name": "Zoë"}`
	require.Equal(t, []kafkaapi.ReceiveInput{{Value: &zoe}, {Value: &empty}, {Value: &empty}}, starter.inputs)
}

// With byteValues, the operation's input is exactly {valueBytes}, the message's bytes, whatever
// they are: a value that isn't valid UTF-8 is delivered, not dead-lettered. A tombstone (null value)
// and an empty value are both sent as empty bytes, which the input encodes as "".
func TestInbound_ByteValuesSendsTheBytes(t *testing.T) {
	cfg := testenv.Kafka(t)
	binary := []byte{0xff, 0x00, 0xfe, 'a'}
	produceRecords(t, cfg,
		&kgo.Record{Key: []byte("k"), Value: binary, Headers: []kgo.RecordHeader{{Key: "h", Value: []byte("x")}}},
		&kgo.Record{Value: []byte("text")},
		&kgo.Record{Key: []byte("deleted")}, // a tombstone
		&kgo.Record{Value: []byte{}},
	)
	starter := newFakeStarter()
	startInbound(t, cfg, "g", starter, func(rd *reader) { rd.byteValues = true })
	starter.waitFor(t, 4)
	require.Equal(t, []kafkaapi.ReceiveInput{{ValueBytes: binary}, {ValueBytes: []byte("text")}, {ValueBytes: []byte{}}, {ValueBytes: []byte{}}},
		starter.inputs)
	for _, in := range starter.inputs[2:] {
		encoded, err := json.Marshal(in)
		require.NoError(t, err)
		require.JSONEq(t, `{"valueBytes": ""}`, string(encoded))
	}
	require.Empty(t, deadLetters(t, cfg, 1), "nothing dead-lettered")
}

// newReader gives the reader its consumer's byteValues and deleteDeadLetters.
func TestNewReader_ConsumerSettings(t *testing.T) {
	cfg := config{kafka: testenv.Kafka(t)}
	for _, c := range []setup.Consumer{
		{Topic: testenv.Topic, Group: "g1", StartFrom: kafka.StartFromOldest, DeadLetterTopic: testenv.DeadLetterTopic},
		{Topic: testenv.Topic, Group: "g2", StartFrom: kafka.StartFromOldest, DeleteDeadLetters: true, ByteValues: true},
	} {
		r, err := newReader(cfg, c, newFakeStarter(), nil, slog.Default())
		require.NoError(t, err)
		t.Cleanup(r.member.Close)
		require.Equal(t, c.ByteValues, r.byteValues, c.Group)
		require.Equal(t, c.DeleteDeadLetters, r.deleteDeadLetters, c.Group)
	}
}

// A message whose value isn't valid UTF-8 can't be a string input: it goes to the dead-letter
// topic, unchanged, with the reason, and is never sent. The stream carries on past it.
func TestInbound_NonUTF8ValueGoesToTheDeadLetterTopic(t *testing.T) {
	cfg := testenv.Kafka(t)
	binary := []byte{0xff, 0xfe, 'a'}
	produceRecords(t, cfg, &kgo.Record{Value: binary}, &kgo.Record{Value: []byte("good")})
	starter := newFakeStarter()
	startInbound(t, cfg, "g", starter)
	starter.waitFor(t, 1)
	require.Equal(t, []string{"good"}, starter.values())

	dls := deadLetters(t, cfg, 1)
	require.Len(t, dls, 1)
	require.Equal(t, binary, dls[0].Value)
	headers := map[string]string{}
	for _, h := range dls[0].Headers {
		headers[h.Key] = string(h.Value)
	}
	require.Equal(t, testenv.Topic+"/0/0", headers[kafka.DeadLetterSourceHeader])
	require.Contains(t, headers[kafka.DeadLetterReasonHeader], "not valid UTF-8")
	starter.mu.Lock()
	defer starter.mu.Unlock()
	require.Zero(t, starter.attempts[opID(t, cfg, 0, 0)], "never sent")
}

// The topic's identity is asked for every message, so a topic deleted and created again while the
// Inbound Connector runs gets operation IDs of its own.
func TestInbound_IdentityIsCheckedForEveryMessage(t *testing.T) {
	cfg := testenv.Kafka(t)
	var current atomic.Value
	current.Store(kafka.TopicIdentity{Cluster: "c", TopicID: "first"})
	starter := newFakeStarter()
	startInbound(t, cfg, "g", starter, func(rd *reader) {
		rd.identify = func(context.Context) (kafka.TopicIdentity, error) { return current.Load().(kafka.TopicIdentity), nil }
	})

	produce(t, cfg, 0, "m0")
	starter.waitFor(t, 1)
	second := kafka.TopicIdentity{Cluster: "c", TopicID: "second"}
	current.Store(second)
	produce(t, cfg, 0, "m1")
	starter.waitFor(t, 2)

	first, again := recordAt(t, cfg, 0, 0), recordAt(t, cfg, 0, 1)
	starter.mu.Lock()
	defer starter.mu.Unlock()
	require.Equal(t, operationID(sourceKey(kafka.TopicIdentity{Cluster: "c", TopicID: "first"}, testenv.Topic, "g"), first), starter.ids[0])
	require.Equal(t, operationID(sourceKey(second, testenv.Topic, "g"), again), starter.ids[1])
}

// With deleteDeadLetters, a message that can't be delivered is deleted: nothing is written, and
// the stream commits past it.
func TestInbound_DeleteDeadLetters(t *testing.T) {
	cfg := testenv.Kafka(t)
	produce(t, cfg, 0, "bad", "good")
	starter := newFakeStarter()
	starter.fail = func(value string, _ int) error {
		if value == "bad" {
			return fmt.Errorf("%w: input exceeds size limit", nexussend.ErrTooLarge)
		}
		return nil
	}
	r := startInbound(t, cfg, "g", starter, func(rd *reader) {
		rd.deleteDeadLetters = true
		rd.deadLetters = failingWriter{t}
	})
	starter.waitFor(t, 1)
	require.Equal(t, []string{"good"}, starter.values())
	require.Empty(t, deadLetters(t, cfg, 1), "nothing reaches the dead-letter topic")

	r.stop()
	produce(t, cfg, 0, "after")
	next := newFakeStarter()
	startInbound(t, cfg, "g", next)
	next.waitFor(t, 1)
	require.Equal(t, []string{"after"}, next.values(), "the deleted message was committed past")
}

// failingWriter fails the test if anything is written to the dead-letter topic.
type failingWriter struct{ t *testing.T }

func (w failingWriter) Write(context.Context, *kgo.Record) error {
	w.t.Error("wrote to the dead-letter topic")
	return nil
}

// The ID is kafka-<source>-<partition>-<offset>-<timestamp in Unix ms>. The same message read again
// gets the same ID; a different message at the same position (offsets reused) gets another.
func TestOperationID(t *testing.T) {
	const ts = "2026-12-07T10:00:00.123Z"
	rec := kafka.Record{Topic: "orders", Partition: 2, Offset: 41, Timestamp: ts, Value: []byte("v")}
	require.Equal(t, "kafka-src-2-41-1796637600123", operationID("src", rec))
	again := kafka.Record{Topic: "orders", Partition: 2, Offset: 41, Timestamp: ts, Value: []byte("v")}
	require.Equal(t, operationID("src", rec), operationID("src", again), "a message read again gets the same ID")
	reused := kafka.Record{Topic: "orders", Partition: 2, Offset: 41, Timestamp: "2026-12-08T09:00:00Z", Value: []byte("other")}
	require.NotEqual(t, operationID("src", rec), operationID("src", reused), "another message at a reused offset gets another ID")
	require.NotEqual(t, operationID("src", rec), operationID("src", kafka.Record{Partition: 2, Offset: 42, Timestamp: ts}))
	require.NotEqual(t, operationID("src", rec), operationID("src", kafka.Record{Partition: 3, Offset: 41, Timestamp: ts}))
}

// The source key is stable, and differs for every part of the source, including names that
// would run together if joined with the ID's separator.
func TestSourceKey(t *testing.T) {
	id := kafka.TopicIdentity{Cluster: "cluster", TopicID: "topic-id"}
	key := sourceKey(id, "orders", "billing")
	require.Len(t, key, 32)
	require.Equal(t, key, sourceKey(id, "orders", "billing"))
	// Topic "a-b" with group "c", and topic "a" with group "b-c", both join to "a-b-c".
	require.NotEqual(t, sourceKey(id, "a-b", "c"), sourceKey(id, "a", "b-c"))
	require.NotEqual(t, key, sourceKey(id, "orders", "shipping"))
	require.NotEqual(t, key, sourceKey(id, "orders2", "billing"))
	require.NotEqual(t, key, sourceKey(kafka.TopicIdentity{Cluster: "other", TopicID: "topic-id"}, "orders", "billing"))
	require.NotEqual(t, key, sourceKey(kafka.TopicIdentity{Cluster: "cluster", TopicID: "recreated"}, "orders", "billing"))
}

// The Inbound Connector finds the topic's identity in Kafka.
func TestIdentify(t *testing.T) {
	cfg := testenv.Kafka(t)
	id, err := kafka.Identify(context.Background(), cfg, testenv.Topic)
	require.NoError(t, err)
	require.NotEmpty(t, id.Cluster)
	require.NotEmpty(t, id.TopicID)
}

// inboundEnv is a valid Inbound Connector environment, with one consumer, with vars added; an empty
// value unsets a variable.
func inboundEnv(vars settings.Map) settings.Map {
	env := settings.Map{
		"KAFKA_BROKERS": "localhost:9092",
		"INBOUND_CONFIG": `{"consumers": [{"topic": "events", "endpoint": "ep", "group": "events-reader", ` +
			`"service": "KafkaMessageReceiver", "operation": "receive", "deadLetterTopic": "events-dlq"}]}`,
	}
	for k, v := range vars {
		if v == "" {
			delete(env, k)
		} else {
			env[k] = v
		}
	}
	return env
}

func TestConfigFrom(t *testing.T) {
	cfg, err := configFrom(inboundEnv(nil))
	require.NoError(t, err)
	require.Len(t, cfg.consumers, 1)
	r := cfg.consumers[0]
	require.Equal(t, "events", r.Topic)
	require.Equal(t, "events-reader", r.Group)
	require.Equal(t, "ep", r.Endpoint)
	require.Equal(t, "events-dlq", r.DeadLetterTopic)
	require.Equal(t, 24*time.Hour, r.OperationTimeout)
	require.Equal(t, kafkaapi.KafkaMessageReceiver.ServiceName, r.Service)
	require.Equal(t, kafkaapi.KafkaMessageReceiver.Receive.Name(), r.Operation)
	require.Equal(t, "INBOUND_CONFIG", cfg.source)
	require.Equal(t, 5*time.Minute, cfg.statusInterval)

	_, err = configFrom(inboundEnv(settings.Map{"INBOUND_CONFIG": `{"consumers": [{"topic": "events"}]}`}))
	require.ErrorContains(t, err, "consumers[0] (events): set endpoint")

	_, err = configFrom(inboundEnv(settings.Map{"INBOUND_CONFIG": ""}))
	require.EqualError(t, err, "set INBOUND_CONFIG to the consumers, as JSON, or INBOUND_CONFIG_FILE to a file holding them")
}

// The startup report shows every consumer's settings, marks where each came from, never shows the
// password, and says what each consumer will do.
func TestReport(t *testing.T) {
	env := inboundEnv(settings.Map{
		"KAFKA_USERNAME": "connector", "KAFKA_PASSWORD": "secret-password",
		"INBOUND_CONFIG": `{"defaults": {"operationTimeout": "2h", "service": "KafkaMessageReceiver", "operation": "receive"}, "consumers": [
			{"topic": "events", "endpoint": "ep", "group": "eg", "deadLetterTopic": "events-dlq"},
			{"topic": "orders", "endpoint": "op", "group": "og", "deleteDeadLetters": true, "operationTimeout": "1h", "byteValues": true}]}`,
	})
	cfg, err := configFrom(env)
	require.NoError(t, err)
	report := cfg.report(env, client.Options{Namespace: "connectors", HostPort: "localhost:7233"})
	require.NotContains(t, report, "secret-password")
	require.Contains(t, report, "KAFKA_PASSWORD is set")
	require.Regexp(t, `consumers +INBOUND_CONFIG\n`, report)
	require.Contains(t, report, "Consumer 0: events")
	require.Contains(t, report, "Consumer 1: orders")
	require.Regexp(t, `operationTimeout +2h \(from defaults\)`, report)
	require.Regexp(t, `operationTimeout +1h\n`, report)
	for _, gone := range []string{"batchSize", "batchTimeLimit", "maxInputBytes", "ordering", "maxMessagesPerMinute"} {
		require.NotContains(t, report, gone)
	}
	require.Regexp(t, `startFrom +oldest \(default\)`, report)
	require.Regexp(t, `group +eg\n`, report)
	require.Regexp(t, `group +og\n`, report)
	require.Regexp(t, `service +KafkaMessageReceiver \(from defaults\)`, report)
	require.Regexp(t, `operation +receive \(from defaults\)`, report)
	require.Contains(t, report, `Topic "events": Send messages that can't be delivered (a value that isn't valid UTF-8, or too large for an operation's input) to the topic "events-dlq".`)
	require.Contains(t, report, `Topic "orders": Delete messages that can't be delivered (too large for an operation's input):`)
	require.Regexp(t, `byteValues +false \(default\)`, report)
	require.Regexp(t, `byteValues +true\n`, report)
	require.Contains(t, report, `Topic "orders": Read one message at a time and start one standalone Nexus operation for it, `+
		`KafkaMessageReceiver/receive through the endpoint "op", whose input is {"valueBytes": ...}, the message's value as bytes, base64 in JSON, allowed 1h0m0s to complete`)
	require.Contains(t, report, `Topic "events": Read one message at a time and start one standalone Nexus operation for it, `+
		`KafkaMessageReceiver/receive through the endpoint "ep", whose input is {"value": ...}, the message's value as a string, allowed 2h0m0s to complete, then commit it.`)
	require.Contains(t, report, `Topic "events": A message read again after a crash or a rebalance gets the same operation ID, `+
		`so it is never delivered to two operations.`)
	require.Contains(t, report, "INBOUND_STATUS_INTERVAL")
	require.Contains(t, report, "KAFKA_CLIENT_LOG_LEVEL")
}

// With nothing delivered for statusInterval, the Inbound Connector says it is waiting and which
// partitions it has, or that it has none, so a quiet topic can be told from a stall.
func TestReportStatus(t *testing.T) {
	for _, tc := range []struct {
		name  string
		parts []int32
		want  string
	}{
		{"with partitions", []int32{0, 2}, `msg="Waiting for messages" topic=events partitions="[0 2]"`},
		{"without partitions", nil, "the consumer group has given this Inbound Connector no partitions"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var buf syncBuffer
			r := &reader{
				topic: "events", group: "g", statusInterval: 20 * time.Millisecond,
				partitions: func() []int32 { return tc.parts },
				logger:     slog.New(slog.NewTextHandler(&buf, nil)).With("topic", "events"),
			}
			r.lastDelivered.Store(time.Now().Add(-time.Hour).UnixNano())
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			go r.reportStatus(ctx)
			require.Eventually(t, func() bool { return strings.Contains(buf.String(), tc.want) }, 2*time.Second, 10*time.Millisecond, buf.String())
			require.Contains(t, buf.String(), "lastDelivered=")
		})
	}
}

// No status line while messages are being delivered.
func TestReportStatus_QuietWhileDelivering(t *testing.T) {
	var buf syncBuffer
	r := &reader{statusInterval: 50 * time.Millisecond, partitions: func() []int32 { return []int32{0} }, logger: slog.New(slog.NewTextHandler(&buf, nil))}
	r.lastDelivered.Store(time.Now().UnixNano())
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go r.reportStatus(ctx)
	delivering := time.NewTicker(5 * time.Millisecond)
	defer delivering.Stop()
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case <-delivering.C:
				r.lastDelivered.Store(time.Now().UnixNano())
			}
		}
	}()
	require.Never(t, func() bool { return buf.String() != "" }, 300*time.Millisecond, 10*time.Millisecond)
}

// syncBuffer is a strings.Builder safe to write from another goroutine.
type syncBuffer struct {
	mu sync.Mutex
	b  strings.Builder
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

// While a message is being delivered, such as retrying a start, the status line says so instead of "Waiting for messages".
func TestReportStatus_StillDelivering(t *testing.T) {
	var buf syncBuffer
	r := &reader{topic: "events", statusInterval: 20 * time.Millisecond, partitions: func() []int32 { return []int32{0} }, logger: slog.New(slog.NewTextHandler(&buf, nil))}
	r.lastDelivered.Store(time.Now().Add(-time.Hour).UnixNano())
	r.deliveryStarted.Store(time.Now().Add(-time.Minute).UnixNano())
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go r.reportStatus(ctx)
	require.Eventually(t, func() bool { return strings.Contains(buf.String(), "Still delivering a message") }, 2*time.Second, 10*time.Millisecond)
	require.NotContains(t, buf.String(), "Waiting for messages")
}

// newConsumerReader joins group for topic and returns a reader that sends through sender, not yet
// running.
func newConsumerReader(t *testing.T, cfg kafka.Config, topic, group string, sender nexussend.Sender) *reader {
	t.Helper()
	join := func() (*kafka.GroupMember, error) {
		return kafka.NewGroupMember(cfg, topic, group, kafka.StartFromOldest)
	}
	member, err := join()
	require.NoError(t, err)
	r := &reader{
		join:              join,
		sender:            nexussend.NewRetrying(sender, func(int) time.Duration { return 10 * time.Millisecond }, slog.Default()),
		topic:             topic,
		group:             group,
		deleteDeadLetters: true,
		logger:            slog.Default().With("topic", topic),
		retryDelay:        func(int) time.Duration { return 10 * time.Millisecond },
		rejoinDelay:       func(int) time.Duration { return 10 * time.Millisecond },
	}
	r.use(member)
	return r
}

// groupMembers is how many members group has in Kafka.
func groupMembers(t *testing.T, cfg kafka.Config, group string) int {
	t.Helper()
	cl, err := kgo.NewClient(kgo.SeedBrokers(cfg.Brokers...))
	require.NoError(t, err)
	defer cl.Close()
	groups, err := kadm.NewClient(cl).DescribeGroups(context.Background(), group)
	require.NoError(t, err)
	return len(groups[group].Members)
}

// When one consumer's reading fails, such as a deleted topic or a failed authorization, that
// consumer logs why, leaves its group, and joins again after a delay, carrying on from its last
// commit; the other consumers never stop. Stopping leaves every group.
func TestRunReaders_FailedConsumerRejoins(t *testing.T) {
	buf := &syncBuffer{}
	old := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(buf, nil)))
	t.Cleanup(func() { slog.SetDefault(old) })
	cfg := testenv.Kafka(t)
	produce(t, cfg, 0, "c0")
	starter := newFakeStarter()
	customers := newConsumerReader(t, cfg, testenv.Topic, "customers-group", starter)
	orders := newConsumerReader(t, cfg, testenv.OrdersTopic, "orders-group", starter)
	failing := customers.member

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { runReaders(ctx, []*reader{customers, orders}); close(done) }()
	starter.waitFor(t, 1)
	require.Eventually(t, func() bool { return groupMembers(t, cfg, "orders-group") == 1 }, 20*time.Second, 50*time.Millisecond)

	failing.Close() // its next read fails: the Kafka client is closed
	require.Eventually(t, func() bool { return strings.Contains(buf.String(), "Reading the topic failed") }, 20*time.Second, 50*time.Millisecond)
	require.Contains(t, buf.String(), "level=ERROR")
	require.Contains(t, buf.String(), "the Kafka client is closed")

	produce(t, cfg, 0, "c1")
	produceTo(t, cfg, testenv.OrdersTopic, 1, "o0")
	starter.waitFor(t, 3)
	require.ElementsMatch(t, []string{"c0", "c1", "o0"}, starter.values(), "c0 isn't delivered again: the rejoined member starts at the commit")
	select {
	case <-done:
		t.Fatal("runReaders stopped when one consumer failed")
	default:
	}
	require.Equal(t, 1, groupMembers(t, cfg, "orders-group"), "the healthy consumer stayed in its group")

	cancel()
	<-done
	require.Zero(t, groupMembers(t, cfg, "customers-group"))
	require.Zero(t, groupMembers(t, cfg, "orders-group"))
}

func TestRejoinBackoff(t *testing.T) {
	require.Equal(t, 5*time.Second, rejoinBackoff(1))
	require.Equal(t, 10*time.Second, rejoinBackoff(2))
	require.Equal(t, 5*time.Minute, rejoinBackoff(7))
	require.Equal(t, 5*time.Minute, rejoinBackoff(100))
}

// A consumer whose endpoint doesn't exist retries forever, and the other consumer still delivers.
func TestRunReaders_ConsumersAreIsolated(t *testing.T) {
	cfg := testenv.Kafka(t)
	produce(t, cfg, 0, "c0")
	produceTo(t, cfg, testenv.OrdersTopic, 1, "o0")
	stuck := nexussend.SenderFunc(func(context.Context, nexussend.Operation) error {
		return errors.New("endpoint not found")
	})
	starter := newFakeStarter()
	customers := newConsumerReader(t, cfg, testenv.Topic, "customers-group", stuck)
	orders := newConsumerReader(t, cfg, testenv.OrdersTopic, "orders-group", starter)

	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() { runReaders(ctx, []*reader{customers, orders}); close(done) }()
	starter.waitFor(t, 1)
	require.Equal(t, []string{"o0"}, starter.values())
	cancel()
	<-done
}

// refusingWriter is a dead-letter writer that refuses for good every record refuse says to, and
// records the rest.
type refusingWriter struct {
	mu      sync.Mutex
	refuse  func(*kgo.Record) bool
	tries   int
	written []*kgo.Record
}

func (w *refusingWriter) Write(_ context.Context, rec *kgo.Record) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.tries++
	if w.refuse(rec) {
		return fmt.Errorf("%w: MESSAGE_TOO_LARGE", kafka.ErrRejected)
	}
	w.written = append(w.written, rec)
	return nil
}

func headerMap(rec *kgo.Record) map[string]string {
	headers := map[string]string{}
	for _, h := range rec.Headers {
		headers[h.Key] = string(h.Value)
	}
	return headers
}

// A dead letter Kafka refuses for good, such as one too large for the dead-letter topic, is written
// without the message's value, key and headers, with where it was, its size and why, so the
// consumer goes on instead of retrying forever; and the log names where the message is.
func TestDeadLetter_RefusedForGoodIsWrittenWithoutTheValue(t *testing.T) {
	var buf syncBuffer
	w := &refusingWriter{refuse: func(rec *kgo.Record) bool { return len(rec.Value) > 0 }}
	r := &reader{deadLetters: w, deadLetterTopic: "dead", group: "g", logger: slog.New(slog.NewTextHandler(&buf, nil)),
		retryDelay: func(int) time.Duration { return time.Millisecond }}
	rec := kafka.Record{Topic: "events", Partition: 3, Offset: 41, Key: []byte("k"), Value: []byte("too large"),
		Headers: []kgo.RecordHeader{{Key: "h", Value: []byte("x")}}}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	require.NoError(t, r.deadLetter(ctx, rec, errNotUTF8))

	require.Len(t, w.written, 1)
	dl := w.written[0]
	require.Equal(t, "dead", dl.Topic)
	require.Empty(t, dl.Value)
	require.NotNil(t, dl.Value, "empty, not a tombstone")
	require.Nil(t, dl.Key)
	headers := headerMap(dl)
	require.NotContains(t, headers, "h")
	require.Equal(t, "events/3/41", headers[kafka.DeadLetterSourceHeader])
	require.Equal(t, "9", headers[kafka.DeadLetterValueSizeHeader])
	require.Equal(t, "g", headers[kafka.DeadLetterGroupHeader])
	require.Contains(t, headers[kafka.DeadLetterReasonHeader], "not valid UTF-8")
	require.Contains(t, headers[kafka.DeadLetterReasonHeader], "MESSAGE_TOO_LARGE")
	require.Contains(t, buf.String(), "level=ERROR")
	require.Contains(t, buf.String(), "written without the message's value")
	require.Contains(t, buf.String(), "partition=3 offset=41")
}

// If Kafka refuses even the dead letter without the value, the message isn't dropped: it retries
// until ctx ends, logging where the message is.
func TestDeadLetter_RefusedEvenWithoutTheValueIsRetried(t *testing.T) {
	var buf syncBuffer
	w := &refusingWriter{refuse: func(*kgo.Record) bool { return true }}
	r := &reader{deadLetters: w, deadLetterTopic: "dead", group: "g", logger: slog.New(slog.NewTextHandler(&buf, nil)),
		retryDelay: func(int) time.Duration { return time.Millisecond }}
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	require.ErrorIs(t, r.deadLetter(ctx, kafka.Record{Topic: "events", Partition: 3, Offset: 41, Value: []byte("v")}, errNotUTF8), context.DeadlineExceeded)
	require.Empty(t, w.written)
	require.Greater(t, w.tries, 4)
	require.Contains(t, buf.String(), "even without the message's value")
	require.Contains(t, buf.String(), "partition=3 offset=41")
}

// While a message waits on the dead-letter topic, the status line says so.
func TestReportStatus_WaitingOnTheDeadLetterTopic(t *testing.T) {
	var buf syncBuffer
	r := &reader{topic: "events", statusInterval: 20 * time.Millisecond, partitions: func() []int32 { return []int32{0} }, logger: slog.New(slog.NewTextHandler(&buf, nil))}
	r.lastDelivered.Store(time.Now().Add(-time.Hour).UnixNano())
	r.deliveryStarted.Store(time.Now().Add(-time.Minute).UnixNano())
	r.deadLettering.Store(true)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go r.reportStatus(ctx)
	require.Eventually(t, func() bool { return strings.Contains(buf.String(), "waiting for the dead-letter topic") }, 2*time.Second, 10*time.Millisecond)
	require.NotContains(t, buf.String(), "waiting for its operation to start")
}

type writerFunc func(context.Context, *kgo.Record) error

func (f writerFunc) Write(ctx context.Context, rec *kgo.Record) error { return f(ctx, rec) }

// A dead letter that can't be written yet is retried, and each retry's log names where the message is.
func TestDeadLetter_RetryLogNamesTheMessage(t *testing.T) {
	var buf syncBuffer
	r := &reader{deadLetterTopic: "dead", group: "g", logger: slog.New(slog.NewTextHandler(&buf, nil)),
		retryDelay:  func(int) time.Duration { return time.Millisecond },
		deadLetters: writerFunc(func(context.Context, *kgo.Record) error { return errors.New("broker unreachable") })}
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	require.Error(t, r.deadLetter(ctx, kafka.Record{Topic: "events", Partition: 3, Offset: 41}, errNotUTF8))
	require.Contains(t, buf.String(), `msg="Could not write to the dead-letter topic; retrying"`)
	require.Regexp(t, `Could not write to the dead-letter topic; retrying".*deadLetterTopic=dead partition=3 offset=41`, buf.String())
}

// With a real dead-letter writer: a dead letter over the dead-letter topic's max.message.bytes is
// refused by the broker (MESSAGE_TOO_LARGE), so it is written without the value, and the stream
// carries on past the message.
func TestInbound_DeadLetterTooLargeForItsTopicIsWrittenWithoutTheValue(t *testing.T) {
	cfg := testenv.Kafka(t)
	cl, err := kgo.NewClient(kgo.SeedBrokers(cfg.Brokers...))
	require.NoError(t, err)
	limit := "2000"
	resp, err := kadm.NewClient(cl).AlterTopicConfigs(context.Background(),
		[]kadm.AlterConfig{{Op: kadm.SetConfig, Name: "max.message.bytes", Value: &limit}}, testenv.DeadLetterTopic)
	cl.Close()
	require.NoError(t, err)
	require.NoError(t, resp[0].Err)

	value := make([]byte, 10_000)
	_, _ = crand.Read(value) // random, so compression can't shrink it under the limit
	value[0] = 0xff          // never valid UTF-8, so it goes to the dead-letter topic
	produceRecords(t, cfg, &kgo.Record{Value: value}, &kgo.Record{Value: []byte("good")})
	starter := newFakeStarter()
	startInbound(t, cfg, "g", starter)
	starter.waitFor(t, 1)
	require.Equal(t, []string{"good"}, starter.values())

	dls := deadLetters(t, cfg, 1)
	require.Len(t, dls, 1)
	require.Empty(t, dls[0].Value)
	headers := headerMap(dls[0])
	require.Equal(t, testenv.Topic+"/0/0", headers[kafka.DeadLetterSourceHeader])
	require.Equal(t, "10000", headers[kafka.DeadLetterValueSizeHeader])
	require.Contains(t, headers[kafka.DeadLetterReasonHeader], "MESSAGE_TOO_LARGE")
}
