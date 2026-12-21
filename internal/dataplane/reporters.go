package dataplane

import (
	"errors"
	"fmt"

	"github.com/prometheus/client_golang/prometheus"
	"go.uber.org/fx"

	"go.temporal.io/proxy/internal/config"
	"go.temporal.io/proxy/internal/metrics"
	"go.temporal.io/proxy/internal/proxy"
	"go.temporal.io/proxy/internal/router"
	"go.temporal.io/proxy/internal/server"
	"go.temporal.io/proxy/internal/services"
)

// reporters provides each request-path metric reporter to the graph, each built
// once. A per-upstream build would register the same Prometheus collectors twice
// and panic. Encryption is nil when no encryption keys are configured.
type reporters struct {
	fx.Out

	Forwarding  *proxy.ForwardingReporter
	Router      *router.Reporter
	Server      *server.Reporter
	Encryption  *proxy.Reporter
	Compression *proxy.CompressionReporter
}

// newReporters builds every reporter against f. Prometheus panics rather than
// erring on a duplicate registration, so recover and return an error: two
// dataplanes over one registry is a caller mistake, not a reason to die.
func newReporters(f *metrics.Factory, c *config.Config, encryption bool) (r reporters, err error) {
	defer func() {
		rec := recover()
		if rec == nil {
			return
		}

		// MustRegister panics with the error Register returned, so wrap it and
		// leave the caller an [prometheus.AlreadyRegisteredError] to match on.
		// Any other panic value can only be reported as it arrived, and names a
		// cause other than the ones guessed at below.
		cause, ok := rec.(error)
		if !ok {
			cause = errors.New(fmt.Sprint(rec))
		}

		// Either shape of configured label can collide: a metadata label adds a
		// duplicate variable label, a fixed one a constant that clashes with a
		// variable. Neither is checkable in config without knowing every
		// collector's label set, so the message names the key instead.
		r, err = reporters{}, fmt.Errorf(
			"dataplane: registering metrics panicked, is another dataplane using this "+
				"registry, or a configured metrics.labels entry colliding with a collector's "+
				"own label: %w", cause,
		)
	}()

	names := make([]string, 0, len(c.Upstreams))
	for i := range c.Upstreams {
		names = append(names, c.Upstreams[i].Name)
	}

	// Only the request-scoped reporters take the metadata labels; internal/kms
	// builds its own from the same factory and emits off a request, where no
	// metadata is in scope to read them from.
	labels := metrics.NewMetadataLabels(c.Metrics.Labels.Metadata)

	// Every forwardable service's methods are reported by name, whether or not
	// the allowlist admits it, so a rejected call to a real method stays visible.
	// Anything else is a path no client of these services sends and is reported
	// as unknown: the label must not take arbitrary caller input.
	methods, err := services.Methods(services.All()...)
	if err != nil {
		return reporters{}, fmt.Errorf("dataplane: listing forwardable methods: %w", err)
	}

	reqLabels := []proxy.ReporterOption{
		proxy.WithMetadataLabels(labels),
		proxy.WithNamespaceLabels(c.Metrics.Labels.Namespace),
	}

	// Compression is always reported, since payloads are always restored whether
	// or not compression is on.
	out := reporters{
		Forwarding:  proxy.NewForwardingReporter(f.ForSubsystem("forwarding"), labels),
		Router:      router.NewReporter(f.ForSubsystem("router"), names, labels),
		Server:      server.NewReporter(f.ForSubsystem("server"), labels, methods),
		Compression: proxy.NewCompressionReporter(f.ForSubsystem("compression"), reqLabels...),
	}

	reportNamespaceOverrides(f, c.Upstreams)

	if encryption {
		out.Encryption = proxy.NewReporter(f.ForSubsystem("encryption"), reqLabels...)
	}

	return out, nil
}

// reportNamespaceOverrides publishes configured overrides before any requests
// arrive. Prefix/suffix translations are implicit and do not create series.
func reportNamespaceOverrides(f *metrics.Factory, upstreams config.UpstreamList) {
	overrides := f.ForSubsystem("namespace").NewGaugeVec(prometheus.GaugeOpts{
		Name: "override_info",
		Help: "Configured explicit namespace translations, with a constant value of 1.",
	}, []string{"upstream", "local_namespace", "remote_namespace"})

	for _, upstream := range upstreams {
		for _, mapping := range upstream.Namespaces.Rules.Overrides {
			overrides.WithLabelValues(upstream.Name, mapping.Local, mapping.Remote).Set(1)
		}
	}
}
