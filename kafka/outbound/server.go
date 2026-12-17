// Package outbound is the Kafka connector's Nexus service, KafkaService, which the Outbound
// Connector (the connector package's Outbound) serves. Its one operation, write, writes one
// message to the topic the write names, if KAFKA_TOPICS lists it. Each call is a synchronous Nexus
// operation, with no activity. To consume a topic, use the Inbound Connector.
//
// One process serves its topics through one Nexus endpoint. Callers with different access run
// separate Outbound Connectors, each with its own KAFKA_TOPICS and NEXUS_TASK_QUEUE, behind an
// endpoint of its own.
package outbound

import (
	"context"
	"log/slog"

	"github.com/nexus-rpc/sdk-go/nexus"
	"github.com/temporalio/nexus-connector-kafka/kafka"
)

// Server writes to the topics the Outbound Connector allows, and logs failed writes.
type Server struct {
	writer     *kafka.Writer
	topics     []string // KAFKA_TOPICS: the topics callers may write to
	report     *failureReport
	stopReport context.CancelFunc
}

// NewServer opens a writer for cfg that writes to topics, and starts the report of failed writes,
// which logs to logger. It doesn't connect to Kafka yet: kgo connects on first use. Close stops
// both.
func NewServer(cfg kafka.Config, topics []string, logger *slog.Logger) (*Server, error) {
	writer, err := kafka.NewWriter(cfg)
	if err != nil {
		return nil, err
	}
	report := newFailureReport(logger)
	ctx, stop := context.WithCancel(context.Background())
	go report.run(ctx)
	return &Server{writer: writer, topics: topics, report: report, stopReport: stop}, nil
}

// Service is the KafkaService Nexus service, to register on the worker.
func (s *Server) Service() *nexus.Service {
	return newService(newTopicWriter(s.writer, s.topics), s.report)
}

// Close stops the report of failed writes and closes the Kafka writer.
func (s *Server) Close() {
	s.stopReport()
	s.writer.Close()
}
