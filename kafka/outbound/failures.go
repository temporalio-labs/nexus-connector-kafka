package outbound

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/nexus-rpc/sdk-go/nexus"
)

// failureReportInterval is the least time between two summaries of one topic's failed writes.
const failureReportInterval = time.Minute

// failureReport logs failed writes. A write that failed for good is logged at once, at ERROR: its
// operation has failed. Failures the caller's server will retry are counted per topic and logged
// as a WARN summary at most once per failureReportInterval per topic: the first at once, the rest
// when the interval has passed, so a failing topic logs about one line a minute however many
// writes fail. Nothing is logged while writes succeed.
type failureReport struct {
	logger *slog.Logger
	now    func() time.Time

	mu     sync.Mutex
	topics map[string]*topicFailures
}

// topicFailures is one topic's retryable failures since its last summary.
type topicFailures struct {
	count      int
	lastErr    *nexus.HandlerError
	lastLogged time.Time // zero if never logged
}

func newFailureReport(logger *slog.Logger) *failureReport {
	return &failureReport{logger: logger, now: time.Now, topics: map[string]*topicFailures{}}
}

// failed records a failed write to topic, which returned he. A final failure can name any topic a
// caller sent, so its log line clips it (truncate).
func (r *failureReport) failed(topic string, he *nexus.HandlerError) {
	if !he.Retryable() {
		r.logger.Error("Write failed for good; it won't be retried", "topic", truncate(topic),
			"kafkaError", writeErrorDetails(he).KafkaError, "retryable", false, "handlerError", string(he.Type), "error", he.Message)
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	f := r.topics[topic]
	if f == nil {
		f = &topicFailures{}
		r.topics[topic] = f
	}
	f.count++
	f.lastErr = he
	if now := r.now(); now.Sub(f.lastLogged) >= failureReportInterval {
		r.summarize(topic, f, now)
	}
}

// flush logs the summary of each topic with failures not yet logged whose interval has passed, or,
// if all, whether it has passed or not.
func (r *failureReport) flush(all bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	now := r.now()
	for topic, f := range r.topics {
		if f.count > 0 && (all || now.Sub(f.lastLogged) >= failureReportInterval) {
			r.summarize(topic, f, now)
		}
	}
}

// summarize logs f's failures and starts topic's next interval. r.mu is held.
func (r *failureReport) summarize(topic string, f *topicFailures, now time.Time) {
	writes := "writes"
	if f.count == 1 {
		writes = "write"
	}
	// The caller's server, not the Outbound Connector, trips the breaker, and then sends no
	// requests at all, so the connector can only warn that it may happen.
	r.logger.Warn(fmt.Sprintf("%d %s to topic %q failed in the last minute; last error: %v (The caller's "+
		"Temporal server retries them. Repeated failures can make it stop sending writes to this "+
		"endpoint, for every topic, for a while (its Nexus circuit breaker), which this log can't show.)",
		f.count, writes, topic, f.lastErr.Message),
		"topic", topic, "failed", f.count, "kafkaError", writeErrorDetails(f.lastErr).KafkaError, "retryable", true)
	f.count = 0
	f.lastErr = nil
	f.lastLogged = now
}

// run calls flush every second until ctx ends, so a topic's summary isn't held back waiting for
// another failure. When ctx ends it logs every summary still held back, so failures counted just
// before shutdown aren't lost.
func (r *failureReport) run(ctx context.Context) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			r.flush(true)
			return
		case <-ticker.C:
			r.flush(false)
		}
	}
}
