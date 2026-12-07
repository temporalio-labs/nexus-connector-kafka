package outbound

import (
	"context"
	"fmt"
	"time"

	"github.com/nexus-rpc/sdk-go/nexus"
	"github.com/temporalio/nexus-connector-kafka/generated/kafkaapi"
	"go.temporal.io/sdk/temporalnexus"
)

// replyMargin is how long before the Nexus request's deadline a write stops waiting for Kafka, so
// the handler can still reply with why it failed rather than let the request time out.
const replyMargin = time.Second

// newService builds the KafkaService Nexus service. Its one operation, write, is synchronous: it
// writes within the Nexus request and returns, with no activity or workflow behind it. Each
// attempt has until replyMargin before the request's deadline (10 seconds by default on the
// server). A failure retrying can fix is a retryable handler error, which the caller's server
// retries with its own backoff until the caller's Nexus operation times out; a write Kafka refused
// for good, or to a topic not allowed, is final (see handlerError).
func newService(w *topicWriter) *nexus.Service {
	write := nexus.NewSyncOperation(kafkaapi.KafkaService.Write.Name(),
		func(ctx context.Context, in kafkaapi.WriteInput, opts nexus.StartOperationOptions) (kafkaapi.WriteOutput, error) {
			writeCtx := ctx
			if deadline, ok := ctx.Deadline(); ok {
				var cancel context.CancelFunc
				writeCtx, cancel = context.WithDeadline(ctx, deadline.Add(-replyMargin))
				defer cancel()
			}
			rec, err := w.write(writeCtx, opts.RequestID, in)
			if err != nil {
				if writeCtx.Err() != nil && ctx.Err() == nil {
					err = fmt.Errorf("%w: Kafka didn't acknowledge the write in time; the Outbound Connector's log has the Kafka client's errors", err)
				}
				return kafkaapi.WriteOutput{}, handlerError(in.Topic, err)
			}
			temporalnexus.GetLogger(ctx).Info("Wrote message", "topic", in.Topic, "partition", rec.Partition, "offset", rec.Offset)
			return kafkaapi.WriteOutput{}, nil
		})
	svc := nexus.NewService(kafkaapi.KafkaService.ServiceName)
	svc.MustRegister(write)
	return svc
}
