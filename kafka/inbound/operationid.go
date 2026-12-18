package inbound

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"time"

	"github.com/temporalio/nexus-connector-kafka/kafka"
)

// This file is the operation IDs: the same message from the same source always gets the same ID,
// so a redelivered message joins the operation already started rather than starting another.

// source is the source key for this message's operation ID (see sourceKey). The topic's identity is
// asked for once after each assignment of partitions (GroupMember.Identity), retrying until Kafka
// answers or ctx ends. A topic deleted and created again gets a new identity when its partitions are
// assigned again; until then, the timestamp in each operation ID tells its messages apart.
func (r *reader) source(ctx context.Context) (string, error) {
	for attempt := 1; ; attempt++ {
		id, err := r.identify(ctx)
		if err == nil {
			return sourceKey(id, r.topic, r.group), nil
		}
		r.logger.Warn("Could not get the topic's identity; retrying", "attempt", attempt, "error", err)
		if err := r.sleep(ctx, attempt); err != nil {
			return "", err
		}
	}
}

// sourceKey names where messages come from: the Kafka cluster, the topic (its ID changes if it
// is deleted and created again), and the consumer group. It is a hash, so names that contain the
// ID's separator can't run together: topic "a-b" with group "c" and topic "a" with group "b-c"
// get different keys.
func sourceKey(id kafka.TopicIdentity, topic, group string) string {
	b, _ := json.Marshal([]string{id.Cluster, id.TopicID, topic, group}) // strings always marshal
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:16])
}

// operationID identifies the operation for rec: its source (see sourceKey), partition, offset and
// timestamp (Unix milliseconds). A message delivered again gets the same ID, so it matches the
// operation already started and is never delivered to two operations.
//
// The timestamp tells apart two different messages at the same position: on brokers before 2.8 a
// topic deleted and created again has no new topic ID and restarts its offsets at 0, and an unclean
// leader election can reuse offsets. Without it the new message would get an earlier message's ID,
// which counts as delivered, so it would be skipped. A message read again keeps its timestamp.
func operationID(source string, rec kafka.Record) string {
	return fmt.Sprintf("kafka-%s-%d-%d-%d", source, rec.Partition, rec.Offset, timestampMillis(rec.Timestamp))
}

// timestampMillis is ts, a Record's RFC 3339 timestamp, in Unix milliseconds, Kafka's own unit; 0
// if it is empty or doesn't parse, which a record read from Kafka never is.
func timestampMillis(ts string) int64 {
	t, err := time.Parse(time.RFC3339Nano, ts)
	if err != nil {
		return 0
	}
	return t.UnixMilli()
}
