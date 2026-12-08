// Package nexusserver mounts the SDK-free Nexus HTTP handler on its own listener.
package nexusserver

import (
	"context"
	"fmt"
	"net/http"

	nexushandler "github.com/temporalio/nexus-connector-inbound-http/handler"
	"go.temporal.io/api/workflowservice/v1"
	"go.uber.org/fx"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"go.temporal.io/proxy/internal/api"
	"go.temporal.io/proxy/internal/auth"
	"go.temporal.io/proxy/internal/config"
	"go.temporal.io/proxy/internal/dataplane"
	"go.temporal.io/proxy/internal/httpserver"
	"go.temporal.io/proxy/internal/rpc"
	"go.temporal.io/proxy/internal/transport/creds"
	"go.temporal.io/proxy/internal/transport/meta"
	"go.temporal.io/proxy/pkg/logger"
	"go.temporal.io/proxy/pkg/logger/tag"
)

var Module = fx.Options(fx.Provide(newServer), fx.Invoke(func(*Server) {}))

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
			return nil, fmt.Errorf("nexus connector %q: %w", connector.Name, err)
		}
		options := nexushandler.Options{Namespace: namespace, Identity: connector.Identity}
		if connector.MaxRequestBodySize != 0 {
			options.MaxRequestBodySize = nexushandler.MaxRequestBodySize(connector.MaxRequestBodySize)
		}
		handler, err := nexushandler.New(mountedClient{workflowservice.NewWorkflowServiceClient(conn)}, options)
		if err != nil {
			return nil, fmt.Errorf("nexus connector %q: %w", connector.Name, err)
		}
		authenticator, err := auth.For(connector.Auth, p.Extensions)
		if err != nil {
			return nil, fmt.Errorf("nexus connector %q: %w", connector.Name, err)
		}

		bounded := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			ctx := rpc.WithOutgoing(r.Context(), func(md metadata.MD) {
				md.Set("client-name", nexushandler.ClientName)
				md.Set("client-version", nexushandler.ClientVersion)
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

// mountedClient keeps the mount's Start policy on its WorkflowService client.
// The shared handler can keep forwarding these fields in standalone mode.
type mountedClient struct {
	workflowservice.WorkflowServiceClient
}

func (c mountedClient) StartNexusOperationExecution(
	ctx context.Context, req *workflowservice.StartNexusOperationExecutionRequest, opts ...grpc.CallOption,
) (*workflowservice.StartNexusOperationExecutionResponse, error) {
	if len(req.GetCompletionCallbacks()) > 0 {
		return nil, status.Error(codes.InvalidArgument, "completionCallbacks must not be provided")
	}
	if len(req.GetLinks()) > 0 {
		return nil, status.Error(codes.InvalidArgument, "links must not be provided")
	}
	return c.WorkflowServiceClient.StartNexusOperationExecution(ctx, req, opts...)
}
