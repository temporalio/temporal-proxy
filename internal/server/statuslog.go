package server

import (
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"go.temporal.io/proxy/pkg/logger"
	"go.temporal.io/proxy/pkg/logger/tag"
)

// StatusLogInterceptor returns a stream server interceptor that logs each RPC
// ending with a non-OK gRPC status, carrying the status message. Metrics count
// such RPCs by code but cannot say why one failed; the message can, for
// instance which upstream limit produced a ResourceExhausted.
//
// The level follows the code, see [statusLevel]. Entries are built only when
// their level is enabled, so OK RPCs and disabled levels do not allocate. The
// method is labeled as the Reporter labels it, so a path it was not told about
// is logged as [MethodUnknown] and a caller cannot put arbitrary text in the log.
//
// Nothing is sampled: sustained throttling logs once per rejected RPC. Place it
// after [Reporter.StreamInterceptor] and before [WithRecoveryHandler], so a
// recovered panic is logged with its Internal status.
func (r *Reporter) StatusLogInterceptor(log logger.Logger) grpc.StreamServerInterceptor {
	return func(
		srv any,
		ss grpc.ServerStream,
		info *grpc.StreamServerInfo,
		handler grpc.StreamHandler,
	) error {
		start := time.Now()
		err := handler(srv, ss)

		code := status.Code(err)
		if code == codes.OK {
			return err
		}

		level := statusLevel(code)
		if log.Enabled(level) {
			logStatus(log, level, r.method(info.FullMethod), code, status.Convert(err).Message(), time.Since(start))
		}

		return err
	}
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
) {
	const msg = "RPC ended with non-OK status"

	tags := []tag.Tag{
		tag.String("method", method),
		tag.String("code", code.String()),
		tag.String("status_message", message),
		tag.String("duration", elapsed.String()),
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
