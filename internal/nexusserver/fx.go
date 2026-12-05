// Package nexusserver mounts the SDK-free Nexus HTTP handler on its own listener.
package nexusserver

import (
	"fmt"
	"net/http"

	"go.temporal.io/api/workflowservice/v1"
	"go.uber.org/fx"
	"google.golang.org/grpc/metadata"

	"go.temporal.io/proxy/internal/api"
	"go.temporal.io/proxy/internal/auth"
	"go.temporal.io/proxy/internal/config"
	"go.temporal.io/proxy/internal/dataplane"
	"go.temporal.io/proxy/internal/httpserver"
	"go.temporal.io/proxy/internal/nexushttp"
	"go.temporal.io/proxy/internal/rpc"
	"go.temporal.io/proxy/internal/transport/creds"
	"go.temporal.io/proxy/internal/transport/meta"
	"go.temporal.io/proxy/pkg/logger"
	"go.temporal.io/proxy/pkg/logger/tag"
)

var Module = fx.Options(fx.Provide(newServer), fx.Invoke(func(*Server) {}))

// Match the standalone connector's client identity for calls from this mount.
const (
	clientName    = "temporal-nexus-connector-inbound-http"
	clientVersion = "0.1.0"
)

// Server distinguishes the Standalone Nexus listener from the shared HTTP server.
type Server struct {
	*httpserver.Server
}

type params struct {
	fx.In
	Config     *config.Config
	Clients    *dataplane.NamespaceClients
	Extensions api.Connections
	Logger     logger.Logger
	Reload     *creds.Reloader
	Lifecycle  fx.Lifecycle
	Shutdowner fx.Shutdowner
}

func newServer(p params) (*Server, error) {
	cfg := &p.Config.HTTP.StandaloneNexus
	if len(cfg.Connectors) == 0 {
		return nil, nil
	}
	log := p.Logger.With(tag.Component("nexus-http"))
	tlsConfig, err := cfg.Listen.Listener(creds.WithReloader(p.Reload, "http/standaloneNexus")).TLSConfig()
	if err != nil {
		return nil, err
	}

	mux := http.NewServeMux()
	for _, connector := range cfg.Connectors {
		namespace := connector.Namespace
		conn, err := p.Clients.ConnFor(namespace)
		if err != nil {
			return nil, fmt.Errorf("Nexus connector %q: %w", connector.Name, err)
		}
		handler, err := nexushttp.NewHandler(workflowservice.NewWorkflowServiceClient(conn), nexushttp.Options{
			Namespace:          namespace,
			Identity:           connector.Identity,
			MaxRequestBodySize: int64(connector.MaxRequestBodySize),
		})
		if err != nil {
			return nil, fmt.Errorf("Nexus connector %q: %w", connector.Name, err)
		}
		authenticator, err := auth.For(connector.Auth, p.Extensions)
		if err != nil {
			return nil, fmt.Errorf("Nexus connector %q: %w", connector.Name, err)
		}

		bounded := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			ctx := rpc.WithOutgoing(r.Context(), func(md metadata.MD) {
				md.Set("client-name", clientName)
				md.Set("client-version", clientVersion)
			})
			ctx, release := conn.OpenResponse(ctx)
			defer release()
			handler.ServeHTTP(w, r.WithContext(ctx))
		})
		// Auth sees the public path and deployment-owned namespace.
		authenticate := auth.HTTPMiddleware(authenticator, meta.HTTPGroupNexus, func(*http.Request) string {
			return namespace
		}, log)
		mux.Handle(connector.PathPrefix+"/", authenticate(http.StripPrefix(connector.PathPrefix, bounded)))
	}

	server := httpserver.New(cfg.Listen.HostPort, mux, tlsConfig, log, func(error) {
		_ = p.Shutdowner.Shutdown(fx.ExitCode(1))
	})
	p.Lifecycle.Append(fx.Hook{OnStart: server.Start, OnStop: server.Stop})

	return &Server{Server: server}, nil
}
