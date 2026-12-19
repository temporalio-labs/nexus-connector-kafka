package kafka

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/temporalio/nexus-connector-kafka/nexus-connector-shared/runner"
)

// This file is the setup page's Kafka checks, which both programs' RunSetupPageTest use
// (kafka/outbound/setuppage.go, kafka/inbound/setuppage.go): finding a topic and reading its last
// message, through this package's own Kafka code.

// Time limits for each Kafka step of a test: finding a topic, and reading its last message.
var (
	identifyTimeout = 10 * time.Second
	readTimeout     = 15 * time.Second
)

// CheckTopic connects to Kafka with cfg, through the programs' own Kafka code, finds topic, and
// reads its last message, without a consumer group and committing nothing, adding what it finds to
// c. It reports whether topic was found.
func CheckTopic(ctx context.Context, cfg Config, topic string, c *runner.SetupPageTestResult) bool {
	if !findTopic(ctx, cfg, topic, "the topic", "", c) {
		return false
	}

	readCtx, cancel := context.WithTimeout(ctx, readTimeout)
	rec, ok, err := ReadLast(readCtx, cfg, topic)
	cancel()
	switch {
	case errors.Is(err, ErrNoneAtEnd):
		c.Passed = append(c.Passed, fmt.Sprintf("Connected to the topic %q and read it, but found no message at its end to show: "+
			"its last entries are transaction markers, as a transactional producer writes.", topic))
	case err != nil:
		c.Problems = append(c.Problems, fmt.Sprintf("Read the last message of %q: %s", topic, withTimeout(err, readTimeout)))
	case !ok:
		c.Passed = append(c.Passed, fmt.Sprintf("The topic %q has no messages to read.", topic))
	default:
		c.Passed = append(c.Passed, describeRecord(topic, rec)...)
	}
	return true
}

// CheckDeadLetterTopic checks that a consumer's dead-letter topic exists and isn't internal.
func CheckDeadLetterTopic(ctx context.Context, cfg Config, topic string, c *runner.SetupPageTestResult) {
	findTopic(ctx, cfg, topic, "the dead-letter topic", "create it, or set deleteDeadLetters to true instead", c)
}

// findTopic connects to Kafka and finds topic, as the programs check every topic at startup: it
// must exist and not be internal. what names it in the messages, such as "the dead-letter topic";
// fix, if any, says what to do when it isn't found. It reports whether topic passed.
func findTopic(ctx context.Context, cfg Config, topic, what, fix string, c *runner.SetupPageTestResult) bool {
	brokers := strings.Join(cfg.Brokers, ",")
	idCtx, cancel := context.WithTimeout(ctx, identifyTimeout)
	id, err := Identify(idCtx, cfg, topic)
	cancel()
	switch {
	case err != nil:
		msg := fmt.Sprintf("Connect to Kafka at %s and find %s %q", brokers, what, topic)
		if fix != "" {
			msg += " (" + fix + ")"
		}
		c.Problems = append(c.Problems, msg+": "+withTimeout(err, identifyTimeout))
		return false
	case id.Internal:
		c.Problems = append(c.Problems, fmt.Sprintf("The topic %q %v.", topic, ErrInternalTopic))
		return false
	}
	c.Passed = append(c.Passed, fmt.Sprintf("Connected to Kafka at %s (cluster %s) and found %s %q.", brokers, id.Cluster, what, topic))
	return true
}

// describeRecord is the message in lines for the page: where it is, then its key, value and
// headers, as text, or base64 if they aren't UTF-8.
func describeRecord(topic string, r Record) []string {
	lines := []string{fmt.Sprintf("Read the last message of %q: partition %d, offset %d, timestamp %s.", topic, r.Partition, r.Offset, r.Timestamp)}
	lines = append(lines, "Key: "+text(r.Key))
	if r.Tombstone {
		lines = append(lines, "Value: none (a tombstone)")
	} else {
		lines = append(lines, "Value: "+text(r.Value))
	}
	for _, h := range r.Headers {
		lines = append(lines, "Header "+h.Key+": "+text(h.Value))
	}
	return lines
}

// maxShown is the most of a key, value or header the page shows, in bytes: enough to recognize
// the message, which can be megabytes.
const maxShown = 300

// text is b as text, or as base64, saying so, if it isn't UTF-8; at most maxShown bytes of it,
// saying how long b is if cut.
func text(b []byte) string {
	if !utf8.Valid(b) {
		n := min(len(b), maxShown/4*3) // whole base64 groups, maxShown bytes once encoded
		return "(base64) " + base64.StdEncoding.EncodeToString(b[:n]) + cut(n, len(b))
	}
	n := min(len(b), maxShown)
	for n < len(b) && !utf8.RuneStart(b[n]) {
		n--
	}
	return string(b[:n]) + cut(n, len(b))
}

// cut says how long a value of total bytes is when only shown of them are on the page.
func cut(shown, total int) string {
	if shown == total {
		return ""
	}
	return fmt.Sprintf("... (%d bytes in all)", total)
}

// withTimeout is err's text, saying so when the time limit ran out, which Kafka's client reports
// only as a deadline.
func withTimeout(err error, limit time.Duration) string {
	if errors.Is(err, context.DeadlineExceeded) {
		return fmt.Sprintf("%v (no answer within %s: check that the brokers are right and reachable)", err, limit)
	}
	return err.Error()
}
