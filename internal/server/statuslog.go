package server

import (
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/time/rate"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"go.temporal.io/proxy/internal/rpc"
	"go.temporal.io/proxy/pkg/logger"
	"go.temporal.io/proxy/pkg/logger/tag"
)

// statusLogRate and statusLogBurst bound the status log per (method, code): a
// burst of statusLogBurst entries, then statusLogRate per second.
const (
	statusLogRate  = rate.Limit(1)
	statusLogBurst = 5
)

// InterceptorOption adjusts what [Reporter.StreamInterceptor] does besides
// recording metrics.
type InterceptorOption func(*interceptorConfig)

type interceptorConfig struct {
	log logger.Logger
	now func() time.Time
}

// WithStatusLog makes [Reporter.StreamInterceptor] also log each RPC ending with
// a non-OK gRPC status to log, carrying the status message. Metrics count such
// RPCs by code but cannot say why one failed; the message can, for instance
// which upstream limit produced a ResourceExhausted.
//
// The level follows the code, see [statusLevel]. Entries are built only when
// their level is enabled, so OK RPCs and disabled levels do not allocate and
// take no rate limit token. The method is labeled as the Reporter labels it, so
// a path it was not told about is logged as [MethodUnknown] and a caller cannot
// put arbitrary text in the method. The status message is another matter: it can
// quote caller input, such as the router's unknown service name or an upstream's
// InvalidArgument text, and relies on the logger to escape it.
//
// Entries are rate limited per (method, code) to a burst of five, then one per
// second, so sustained throttling cannot flood the log. The method set is
// bounded by the Reporter and the codes by gRPC, so the limiters are too. The
// first entry logged after a key was limited carries a suppressed tag counting
// what was dropped since the key's last entry.
//
// RPCs the proxy has already logged are skipped: an authentication rejection,
// which the authentication interceptor logs with its detailed reason, and a
// recovered panic, which [WithRecoveryHandler] logs with its stack. An upstream
// that answers Unauthenticated or PermissionDenied is not a rejection and is
// logged.
func WithStatusLog(log logger.Logger) InterceptorOption {
	return func(c *interceptorConfig) { c.log = log }
}

// withStatusLogClock replaces the clock the rate limiter reads, for tests.
func withStatusLogClock(now func() time.Time) InterceptorOption {
	return func(c *interceptorConfig) { c.now = now }
}

// statusLog logs RPCs that ended with a non-OK status, rate limited per method
// and code. It is safe for concurrent use.
type statusLog struct {
	log logger.Logger
	now func() time.Time

	mu   sync.Mutex
	keys map[statusKey]*statusLimiter
}

type statusKey struct {
	method string
	code   codes.Code
}

// statusLimiter admits entries for one key and counts those it refused since the
// last one admitted.
type statusLimiter struct {
	limiter    *rate.Limiter
	suppressed atomic.Int64
}

func newStatusLog(c *interceptorConfig) *statusLog {
	now := c.now
	if now == nil {
		now = time.Now
	}

	return &statusLog{log: c.log, now: now, keys: make(map[statusKey]*statusLimiter)}
}

// record logs an RPC that ended with err, a non-OK status carrying code. method
// is the Reporter's label for it.
func (s *statusLog) record(method string, code codes.Code, err error, elapsed time.Duration) {
	if code == codes.OK {
		return
	}

	// Ahead of the skip check, whose errors.As allocates: a disabled level must
	// cost nothing.
	level := statusLevel(code)
	if !s.log.Enabled(level) || alreadyLogged(err) {
		return
	}

	l := s.limiterFor(statusKey{method: method, code: code})
	if !l.limiter.AllowN(s.now(), 1) {
		l.suppressed.Add(1)
		return
	}

	logStatus(s.log, level, method, code, status.Convert(err).Message(), elapsed, l.suppressed.Swap(0))
}

func (s *statusLog) limiterFor(k statusKey) *statusLimiter {
	s.mu.Lock()
	defer s.mu.Unlock()

	l, ok := s.keys[k]
	if !ok {
		l = &statusLimiter{limiter: rate.NewLimiter(statusLogRate, statusLogBurst)}
		s.keys[k] = l
	}

	return l
}

// alreadyLogged reports whether the proxy logged err where it arose, so logging
// it again here would only repeat it.
func alreadyLogged(err error) bool {
	var pe *rpc.PanicError

	return rpc.IsRejection(err) || errors.As(err, &pe)
}

// statusLevel is how loudly an RPC ending with code is logged. Throttling and
// server faults warn; refusals caused by the request or the caller's identity
// are informational. Everything else, notably DeadlineExceeded and Canceled,
// stays at debug: idle long polls end that way constantly.
func statusLevel(code codes.Code) logger.Level {
	switch code {
	case codes.ResourceExhausted, codes.Unavailable, codes.Internal, codes.Unknown, codes.DataLoss:
		return logger.LevelWarn
	case codes.PermissionDenied, codes.Unauthenticated, codes.InvalidArgument,
		codes.FailedPrecondition, codes.Unimplemented, codes.OutOfRange, codes.Aborted:
		return logger.LevelInfo
	default:
		return logger.LevelDebug
	}
}

func logStatus(
	log logger.Logger,
	level logger.Level,
	method string,
	code codes.Code,
	message string,
	elapsed time.Duration,
	suppressed int64,
) {
	const msg = "RPC ended with non-OK status"

	tags := []tag.Tag{
		tag.String("method", method),
		tag.String("code", code.String()),
		tag.String("status_message", message),
		tag.String("duration", elapsed.String()),
	}
	if suppressed > 0 {
		tags = append(tags, tag.Tag{Key: "suppressed", Value: suppressed})
	}

	switch level {
	case logger.LevelWarn:
		log.Warn(msg, tags...)
	case logger.LevelInfo:
		log.Info(msg, tags...)
	default:
		log.Debug(msg, tags...)
	}
}
