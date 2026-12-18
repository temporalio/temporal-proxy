package server

import (
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"go.temporal.io/proxy/pkg/logger"
)

func TestStatusLogDisabledLevelCostsNothing(t *testing.T) {
	// Not parallel: AllocsPerRun measures the whole process.
	sl := newStatusLog(&interceptorConfig{log: logger.NewNoopLogger()})
	err := status.Error(codes.ResourceExhausted, "limit reached")

	allocs := testing.AllocsPerRun(100, func() {
		sl.record("/svc/Fail", codes.ResourceExhausted, err, time.Millisecond)
	})

	require.Zero(t, allocs)
	require.Empty(t, sl.keys, "a disabled level must not create a limiter")
}
