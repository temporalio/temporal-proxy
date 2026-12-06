// Package server provides the gRPC server the gateway listens on, with a
// built-in health service and a periodic health check.
package server

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/encoding"
	// Blank import registers the gzip compressor. grpc-go only decompresses
	// encodings that some package imports, and SDK clients send gzip by default.
	_ "google.golang.org/grpc/encoding/gzip"
	"google.golang.org/grpc/health"
	"google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/test/bufconn"

	"go.temporal.io/proxy/internal/transport/creds"
	"go.temporal.io/proxy/pkg/logger"
	"go.temporal.io/proxy/pkg/logger/tag"
)

const (
	// defaultShutdownTimeout bounds the drain in [Server.Stop]. The gateway
	// proxies long-poll methods that block 60s+, so a budget that waits them out
	// would stall every restart; dropping them instead is safe because callers
	// re-poll.
	defaultShutdownTimeout = 5 * time.Second

	// minShutdownTimeout keeps a zero or negative [WithShutdownTimeout] from
	// turning Stop into an immediate kill: an already-answered call still flushes.
	minShutdownTimeout = 50 * time.Millisecond
)

// defaultKeepaliveEnforcement admits the keepalive pings Temporal SDKs send,
// with the policy a Temporal Service frontend applies by default
// (frontend.keepAliveMinTime and frontend.keepAlivePermitWithoutStream). The
// SDKs ping every 30s, including when no call is open, and gRPC's own default
// refuses both: it allows one ping every five minutes while a call is open and
// one every two hours while none is, answering a faster ping with a GOAWAY that
// closes the connection and the calls on it.
var defaultKeepaliveEnforcement = keepalive.EnforcementPolicy{
	MinTime:             10 * time.Second,
	PermitWithoutStream: true,
}

type (
	// Server is a gRPC server with a built-in health service and a
	// configurable periodic health check.
	Server struct {
		grpcSvr   *grpc.Server
		healthSvr *health.Server

		// loopbackSvr serves loopbackLis, the in-process listener the liveness
		// check dials. Both are nil unless [WithLoopbackHealthCheck] asked for
		// them; see [loopbackCheck] for why the check needs a server of its own.
		loopbackSvr *grpc.Server
		loopbackLis *bufconn.Listener

		creds           Credentials
		healthCheck     HealthCheck
		healthServices  []string
		shutdownTimeout time.Duration
		hostPort        string
		serveCtx        context.Context
		abort           func(error)
		abortOnce       sync.Once

		// mu guards logger and cancelFunc, which Serve writes from its own
		// goroutine while Stop reads them from the caller's goroutine, and the
		// listener Start binds.
		mu         sync.Mutex
		cancelFunc context.CancelFunc
		logger     logger.Logger
		lis        net.Listener
		addr       net.Addr
		stopping   bool
	}

	// Credentials produces the [grpc.ServerOption] used to configure
	// transport security for inbound connections and reports whether that
	// transport is encrypted.
	Credentials interface {
		ServerOption() (grpc.ServerOption, error)
		Encrypted() bool
	}

	// Option configures a [Server] at construction time.
	Option interface {
		apply(*options)
	}

	options struct {
		creds              Credentials
		healthCheck        HealthCheck
		hostPort           string
		serveCtx           context.Context
		abort              func(error)
		loopback           *loopbackTimings
		healthServices     []string
		logger             logger.Logger
		shutdownTimeout    time.Duration
		streamInterceptors []grpc.StreamServerInterceptor
		unknownHandler     grpc.StreamHandler
		serverCodec        encoding.CodecV2
		keepalive          keepalive.EnforcementPolicy
	}

	optFunc func(*options)

	// loopbackTimings carries what [WithLoopbackHealthCheck] was asked for. The
	// check itself cannot be built until [New] has the listener, so the request
	// is recorded and resolved there.
	loopbackTimings struct {
		interval time.Duration
		timeout  time.Duration
	}
)

// New constructs a [Server]. When no options are supplied, it uses insecure
// credentials, a default health check that always reports SERVING,
// [logger.Default], a five second drain budget, context.Background for
// [WithContext], and the keepalive policy of a Temporal Service frontend.
func New(sopts ...Option) (*Server, error) {
	opts := &options{
		creds:           creds.NewListener(creds.Insecure()),
		serveCtx:        context.Background(),
		healthCheck:     defaultHealthCheck(),
		logger:          logger.Default(),
		shutdownTimeout: defaultShutdownTimeout,
		keepalive:       defaultKeepaliveEnforcement,
	}
	for _, opt := range sopts {
		opt.apply(opts)
	}

	svrCreds, err := opts.creds.ServerOption()
	if err != nil {
		return nil, err
	}

	svr := grpc.NewServer(opts.serverOptions(svrCreds)...)

	// add health check
	hc := health.NewServer()
	grpc_health_v1.RegisterHealthServer(svr, hc)

	// Seeded here rather than in the health loop so every entry exists before the
	// first connection is accepted.
	for _, name := range opts.healthServices {
		hc.SetServingStatus(name, grpc_health_v1.HealthCheckResponse_SERVING)
	}

	s := &Server{
		grpcSvr:         svr,
		healthSvr:       hc,
		creds:           opts.creds,
		healthCheck:     opts.healthCheck,
		healthServices:  opts.healthServices,
		logger:          opts.logger,
		shutdownTimeout: opts.shutdownTimeout,
		hostPort:        opts.hostPort,
		serveCtx:        opts.serveCtx,
		abort:           opts.abort,
	}

	// Resolved last rather than inside an option, since both halves are built
	// from the whole resolved set and the check needs the listener.
	if opts.loopback != nil {
		s.loopbackLis = bufconn.Listen(loopbackBuffer)
		s.loopbackSvr = newLoopbackServer(opts, hc)
		s.healthCheck = newLoopbackCheck(s.loopbackLis, opts.loopback.interval, opts.loopback.timeout, opts.logger)
	}

	return s, nil
}

// WithCredentials sets the transport credentials used for inbound connections.
func WithCredentials(creds Credentials) Option {
	return optFunc(func(o *options) { o.creds = creds })
}

// WithHostPort sets the address [Server.Start] binds. Port zero picks a free
// port, which [Server.Addr] then reports. Required by Start, and unused by
// [Server.Serve], which is handed its listener.
func WithHostPort(hostPort string) Option {
	return optFunc(func(o *options) { o.hostPort = hostPort })
}

// WithContext sets the context [Server.Start] serves on, usually the process
// context. Cancelling it ends the health check, which then reports every entry
// as not serving, but not serving itself: only [Server.Stop] does that, and
// neither reaches the [WithAbort] function.
func WithContext(ctx context.Context) Option {
	return optFunc(func(o *options) { o.serveCtx = ctx })
}

// WithAbort sets a function called at most once, from the serving goroutine,
// when a server started with [Server.Start] stops serving for a reason other
// than [Server.Stop]. It must not block and must not call back into the Server.
// Without one, the log entry is the only record of the stop.
func WithAbort(fn func(error)) Option {
	return optFunc(func(o *options) { o.abort = fn })
}

// WithStreamInterceptor appends stream server interceptors. They are chained in
// the order supplied across all calls and run before the handler.
func WithStreamInterceptor(in ...grpc.StreamServerInterceptor) Option {
	return optFunc(func(o *options) { o.streamInterceptors = append(o.streamInterceptors, in...) })
}

// WithUnknownServiceHandler installs a catch-all handler invoked for any method
// that is not a locally registered service. Used to transparently forward
// unmatched requests.
func WithUnknownServiceHandler(h grpc.StreamHandler) Option {
	return optFunc(func(o *options) { o.unknownHandler = h })
}

// WithServerCodec forces the codec used for all messages on this server. A
// pass-through codec paired with WithUnknownServiceHandler enables transparent
// proxying while locally registered services keep working via codec delegation.
func WithServerCodec(c encoding.CodecV2) Option {
	return optFunc(func(o *options) { o.serverCodec = c })
}

// WithHealthCheck sets the [HealthCheck] used to drive the gRPC health
// service's serving status.
func WithHealthCheck(hc HealthCheck) Option {
	return optFunc(func(o *options) { o.healthCheck = hc })
}

// WithLoopbackHealthCheck drives the serving status from a call the server makes
// to its own Health/Watch, so the status reports whether a request can still
// travel the stream interceptor chain rather than only whether the process
// accepts connections. interval is how often the check runs and timeout bounds
// one run; neither is defaulted here. It takes precedence over
// [WithHealthCheck] regardless of the order the two are supplied in.
func WithLoopbackHealthCheck(interval, timeout time.Duration) Option {
	return optFunc(func(o *options) {
		o.loopback = &loopbackTimings{interval: interval, timeout: timeout}
	})
}

// WithHealthServices names the services the health service answers for, by proto
// full name. Each gets an entry reporting the same status as the unnamed one.
// Names accumulate across calls.
func WithHealthServices(names ...string) Option {
	return optFunc(func(o *options) { o.healthServices = append(o.healthServices, names...) })
}

// WithLogger sets the logger used by the server.
func WithLogger(log logger.Logger) Option {
	return optFunc(func(o *options) { o.logger = log })
}

// WithShutdownTimeout bounds how long [Server.Stop] waits for in-flight calls
// before dropping them. It defaults to five seconds and is clamped to a 50ms
// floor. Stop also honours its Context, so the effective budget is whichever
// expires first; a Context already cancelled forces immediately.
func WithShutdownTimeout(d time.Duration) Option {
	return optFunc(func(o *options) { o.shutdownTimeout = max(minShutdownTimeout, d) })
}

// Start binds the [WithHostPort] address and serves on it in the background,
// returning once the listener is accepting. ctx bounds the bind only: serving
// continues until [Server.Stop], and the health check until then or until the
// [WithContext] context is cancelled. A serving failure after Start returns
// reaches the [WithAbort] function instead.
//
// Call it at most once, and not alongside [Server.Serve]. A Server is not
// restartable after Stop.
func (s *Server) Start(ctx context.Context) error {
	if s.hostPort == "" {
		return errors.New("server: Start requires WithHostPort")
	}

	lis, err := (&net.ListenConfig{}).Listen(ctx, "tcp", s.hostPort)
	if err != nil {
		return fmt.Errorf("failed to create listener: %w", err)
	}

	s.mu.Lock()
	s.lis = lis
	s.addr = lis.Addr()
	s.mu.Unlock()

	// Served on the WithContext context rather than ctx, which is a startup
	// deadline.
	go func() {
		err := s.Serve(s.serveCtx, lis)

		s.mu.Lock()
		stopping := s.stopping
		s.mu.Unlock()

		// An error once Stop has begun is an ordinary shutdown race.
		if err == nil || stopping || s.abort == nil {
			return
		}

		s.abortOnce.Do(func() { s.abort(fmt.Errorf("gateway stopped serving: %w", err)) })
	}()

	return nil
}

// Addr is the address [Server.Start] bound, including the port chosen for port
// zero, or nil before Start returns successfully. Safe for concurrent use.
func (s *Server) Addr() net.Addr {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.addr
}

// Listener is the listener [Server.Start] bound, or nil before Start returns
// successfully or once [Server.Stop] has begun. Closing it stops serving as an
// unexpected exit, which reaches the [WithAbort] function. Safe for concurrent
// use.
func (s *Server) Listener() net.Listener {
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.lis
}

// Serve serves on lis and blocks until the server stops. It also kicks off
// the periodic health check, which runs until ctx is cancelled or [Server.Stop]
// is called.
func (s *Server) Serve(ctx context.Context, lis net.Listener) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	s.mu.Lock()
	s.logger = s.logger.With(tag.Stringer("addr", lis.Addr()))
	if !s.creds.Encrypted() {
		s.logger.Warn("Running with insecure credentials. Configure TLS for production use.")
	}

	s.cancelFunc = cancel
	log := s.logger
	s.mu.Unlock()

	log.Info("Starting the server")
	go s.runHealthCheck(ctx)

	// Served before the real listener, so the check never finds it unaccepted.
	// Stopping the loopback server closes this listener, which is what ends the
	// goroutine.
	if s.loopbackSvr != nil {
		go func() {
			if err := s.loopbackSvr.Serve(s.loopbackLis); err != nil {
				log.Error("The in-process health listener stopped serving", tag.Error(err))
			}
		}()
	}

	// Serve returns a non-nil error only when it stops for a reason other than
	// a graceful stop (GracefulStop makes it return nil), so anything here is a
	// genuine failure worth surfacing.
	if err := s.grpcSvr.Serve(lis); err != nil {
		log.Error("Server stopped serving", tag.Error(err))
		return err
	}

	return nil
}

// Stop shuts the server down, halting the health check loop and draining
// in-flight RPCs. The drain is bounded by whichever expires first: the
// [WithShutdownTimeout] budget or ctx. Past that, remaining calls are dropped.
// It closes the listener [Server.Start] bound, even one Serve never reached.
// It always returns nil; a forced shutdown is logged as a warning rather than
// reported as an error.
func (s *Server) Stop(ctx context.Context) error {
	s.mu.Lock()
	log := s.logger
	cancel := s.cancelFunc
	lis := s.lis
	s.lis = nil
	s.stopping = true
	s.mu.Unlock()

	defer func() {
		// A graceful stop closes the listener Serve was serving on, but one bound
		// by a Start whose goroutine never reached Serve is not.
		if lis != nil {
			_ = lis.Close()
		}
	}()

	log.Info("Shutting down")

	// Flipped here rather than left to the health loop so a probe sees NOT_SERVING
	// before the drain closes the listener, and so a status refresh already in
	// flight cannot push SERVING back out behind it: SetServingStatus is ignored
	// once the health server is shut down.
	s.healthSvr.Shutdown()
	if cancel != nil {
		cancel()
	}

	// Stopped outright rather than drained. Nothing on it is worth preserving,
	// and a check caught mid-run is holding a stream against the very chain this
	// shutdown may be waiting on, so draining it could only add a way to hang.
	if s.loopbackSvr != nil {
		s.loopbackSvr.Stop()
	}

	done := make(chan struct{})
	go func() {
		s.grpcSvr.GracefulStop()
		close(done)
	}()

	// fx runs the remaining OnStop hooks off the same Context, so overrunning it
	// strands them.
	stopCtx, cancelStop := context.WithTimeout(ctx, s.shutdownTimeout)
	defer cancelStop()

	select {
	case <-done:
		log.Info("Server stopped cleanly")
	case <-stopCtx.Done():
		// stopCtx ends on whichever came first, our budget or ctx, so name which.
		// An operator who raises WithShutdownTimeout past the caller's budget
		// otherwise reads a number that never elapsed and tunes the knob that is
		// not binding.
		cause := "shutdown timeout"
		if err := ctx.Err(); err != nil {
			cause = "stop context: " + err.Error()
		}

		log.Warn(
			"Drain ended with calls in flight. Dropping them",
			tag.String("cause", cause),
			tag.String("timeout", s.shutdownTimeout.String()),
		)

		// Closes the transports, so a caller waiting on a call this drain gave up on
		// learns now rather than at its own timeout.
		//
		// Backgrounded because it cannot be relied on to return: GracefulStop waits
		// for handlers while holding the server's lock, which Stop needs, so a
		// handler that never returns wedges both, and Serve with them. That is why
		// Serve is not waited on here and why the deadline is enforced by this
		// select rather than by Stop. The goroutines end with the process, which by
		// this point is what we are.
		go s.grpcSvr.Stop()
	}

	return nil
}

func (s *Server) runHealthCheck(ctx context.Context) {
	next := grpc_health_v1.HealthCheckResponse_SERVING

	for {
		// Every entry reports the same status: the server's health is process-wide.
		s.healthSvr.SetServingStatus("", next)
		for _, name := range s.healthServices {
			s.healthSvr.SetServingStatus(name, next)
		}

		select {
		case <-ctx.Done():
			s.healthSvr.Shutdown()
			return
		case <-time.After(s.healthCheck.Interval()):
			next = s.healthCheck.Status(ctx)
		}
	}
}

// serverOptions builds the server options for one server, taking its transport
// credentials from the caller: the loopback server is assembled from this same
// set so it carries the same interceptor chain, and differs only in being
// credential-free and in marking its streams with [markLoopback].
func (o *options) serverOptions(creds grpc.ServerOption) []grpc.ServerOption {
	opts := []grpc.ServerOption{creds, grpc.KeepaliveEnforcementPolicy(o.keepalive)}
	if len(o.streamInterceptors) > 0 {
		opts = append(opts, grpc.ChainStreamInterceptor(o.streamInterceptors...))
	}

	if o.unknownHandler != nil {
		opts = append(opts, grpc.UnknownServiceHandler(o.unknownHandler))
	}

	if o.serverCodec != nil {
		opts = append(opts, grpc.ForceServerCodecV2(o.serverCodec))
	}

	return opts
}

func (f optFunc) apply(o *options) {
	f(o)
}
