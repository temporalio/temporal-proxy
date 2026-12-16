package proxy

import (
	"context"

	"github.com/prometheus/client_golang/prometheus"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"go.temporal.io/proxy/internal/metrics"
)

// ForwardingReporter counts errors returned by unary forwarding operations.
// A single reporter is shared by all upstreams in the dataplane.
type ForwardingReporter struct {
	errors *prometheus.CounterVec
	labels metrics.MetadataLabels
}

// NewForwardingReporter registers the unary error counter.
// The caller must scope f to the "forwarding" subsystem.
func NewForwardingReporter(f *metrics.Factory, labels metrics.MetadataLabels) *ForwardingReporter {
	return &ForwardingReporter{
		labels: labels,
		errors: f.NewCounter(prometheus.CounterOpts{
			Name: "unary_errors_total",
			Help: "Unary forwarding errors by method, operation and gRPC status code.",
		}, append([]string{"method", "stage", "code"}, labels.Names()...)),
	}
}

// WithForwardingReporter enables unary error metrics on a forwarder.
func WithForwardingReporter(r *ForwardingReporter) ForwarderOption {
	return func(f *Forwarder) { f.reporter = r }
}

// Only resolved methods reach unary. Preserve the original error, including
// upstream status details, even when the downstream context is canceled.
func (f *Forwarder) failure(ctx context.Context, method, stage string, err error) error {
	if f.reporter == nil {
		return err
	}

	// Keep nonstandard status codes from creating arbitrary label values.
	code := status.Code(err)
	if code == codes.OK || code > codes.Unauthenticated {
		code = codes.Unknown
	}
	values := f.reporter.labels.AppendValues(ctx, []string{method, stage, code.String()})
	f.reporter.errors.WithLabelValues(values...).Inc()
	return err
}
