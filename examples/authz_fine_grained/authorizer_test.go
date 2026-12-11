package authz_fine_grained

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"

	"go.temporal.io/proxy/pkg/api/auth/v1"
)

// failingAuthenticator fails every call with err.
type failingAuthenticator struct{ err error }

func (f failingAuthenticator) Authenticate(context.Context, *auth.AuthRequest) (string, error) {
	return "", f.err
}

// badKey is in no table, so no authenticator accepts it.
const badKey = "bad-key"

// TestLocationScoping is the README's use case. Credentials own a prefix and
// admit only the allow-listed methods, and only for the workflow IDs and task
// queues that start with that prefix. Everything else is denied, so a leaked key
// reaches nothing beyond its own location.
func TestLocationScoping(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		req  *auth.AuthRequest
		// reason is a fragment of the denial's reason; empty means the call is
		// admitted.
		reason string
	}{
		// What a location may do to its own workflows and queues.
		{
			name: "polls its own task queue",
			req:  call(workflowService+"PollActivityTaskQueue", &auth.Target{TaskQueue: "loc123/tasks"}, loc123Key),
		},
		{
			name: "signals its own workflow",
			req:  call(workflowService+"SignalWorkflowExecution", &auth.Target{WorkflowId: "loc123/orders-1"}, loc123Key),
		},
		{
			name: "updates its own workflow",
			req:  call(workflowService+"UpdateWorkflowExecution", &auth.Target{WorkflowId: "loc123/orders-1"}, loc123Key),
		},
		{
			name: "completes an Activity by workflow ID",
			req:  call(workflowService+"RespondActivityTaskCompletedById", &auth.Target{WorkflowId: "loc123/orders-1"}, loc123Key),
		},
		{
			name: "heartbeats an Activity by workflow ID",
			req:  call(workflowService+"RecordActivityTaskHeartbeatById", &auth.Target{WorkflowId: "loc123/orders-1"}, loc123Key),
		},
		{
			// The request names no workflow or queue the proxy can read, only a task
			// token that came from one of the location's own polls.
			name: "completes an Activity by task token",
			req:  call(workflowService+"RespondActivityTaskCompleted", nil, loc123Key),
		},
		{
			name: "fails an Activity by task token",
			req:  call(workflowService+"RespondActivityTaskFailed", nil, loc123Key),
		},

		// The SDK's worker lifecycle, which every worker calls whatever it polls.
		{
			// Not optional: the SDK reads the namespace's limits as the worker starts
			// and gives up when it cannot, so denying this stops a worker before its
			// first poll.
			name: "reads the namespace as its worker starts",
			req:  call(workflowService+"DescribeNamespace", &auth.Target{Namespace: "default"}, loc123Key),
		},
		{
			name: "heartbeats the worker itself",
			req:  call(workflowService+"RecordWorkerHeartbeat", &auth.Target{Namespace: "default"}, loc123Key),
		},
		{
			name: "tells the service its worker is going away",
			req:  call(workflowService+"ShutdownWorker", &auth.Target{Namespace: "default"}, loc123Key),
		},

		// Reaching for another location.
		{
			name:   "signals another location's workflow",
			req:    call(workflowService+"SignalWorkflowExecution", &auth.Target{WorkflowId: "loc456/orders-1"}, loc123Key),
			reason: `do not own workflow ID "loc456/orders-1"`,
		},
		{
			name:   "updates another location's workflow",
			req:    call(workflowService+"UpdateWorkflowExecution", &auth.Target{WorkflowId: "loc456/orders-1"}, loc123Key),
			reason: "do not own workflow ID",
		},
		{
			name:   "polls another location's task queue",
			req:    call(workflowService+"PollActivityTaskQueue", &auth.Target{TaskQueue: "loc456/tasks"}, loc123Key),
			reason: `do not own task queue "loc456/tasks"`,
		},
		{
			// The delimiter in the prefix is what stops loc1 from owning loc123's IDs.
			name:   "a prefix of another location's ID is not ownership of it",
			req:    call(workflowService+"SignalWorkflowExecution", &auth.Target{WorkflowId: "loc123/orders-1"}, loc1Key),
			reason: "do not own workflow ID",
		},
		{
			name:   "the location ID alone, with no delimiter, is not owned",
			req:    call(workflowService+"SignalWorkflowExecution", &auth.Target{WorkflowId: "loc123"}, loc123Key),
			reason: "do not own workflow ID",
		},
		{
			name:   "an ID that merely contains the prefix is not owned",
			req:    call(workflowService+"SignalWorkflowExecution", &auth.Target{WorkflowId: "x/loc123/orders-1"}, loc123Key),
			reason: "do not own workflow ID",
		},
		{
			// Empty means unknown, not a name that matches.
			name:   "a signal that names no workflow",
			req:    call(workflowService+"SignalWorkflowExecution", &auth.Target{}, loc123Key),
			reason: "names no workflow ID",
		},
		{
			name:   "a poll that names no task queue",
			req:    call(workflowService+"PollActivityTaskQueue", &auth.Target{}, loc123Key),
			reason: "names no task queue",
		},

		// Everything not on the allow-list, even for the location's own IDs.
		{
			name:   "lists workflows in the namespace",
			req:    call(workflowService+"ListWorkflowExecutions", &auth.Target{Namespace: "default"}, loc123Key),
			reason: "may not call",
		},
		{
			name:   "counts workflows in the namespace",
			req:    call(workflowService+"CountWorkflowExecutions", &auth.Target{Namespace: "default"}, loc123Key),
			reason: "may not call",
		},
		{
			name: "starts a workflow, even under its own ID",
			req: call(workflowService+"StartWorkflowExecution",
				&auth.Target{WorkflowId: "loc123/orders-1", TaskQueue: "loc123/tasks"}, loc123Key),
			reason: "may not call",
		},
		{
			name:   "terminates a workflow, even its own",
			req:    call(workflowService+"TerminateWorkflowExecution", &auth.Target{WorkflowId: "loc123/orders-1"}, loc123Key),
			reason: "may not call",
		},
		{
			name:   "polls Workflow Tasks, which are the cloud side's",
			req:    call(workflowService+"PollWorkflowTaskQueue", &auth.Target{TaskQueue: "loc123/tasks"}, loc123Key),
			reason: "may not call",
		},
		{
			name: "reaches an HTTP route such as the codec server",
			req: &auth.AuthRequest{
				Target: &auth.Target{Http: &auth.HTTPTarget{
					Group: auth.HTTPTarget_GROUP_CODEC_SERVER, Method: "POST", Path: "/default/decode",
				}},
				Credentials: call("", nil, loc123Key).Credentials,
			},
			reason: "an HTTP route",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			client, log := startServer(t, DummyAuthenticatorForTests)

			resp, err := client.Auth(t.Context(), tt.req)
			require.NoError(t, err, "a verdict is an answer, not an error")

			if tt.reason == "" {
				require.Equal(t, auth.AuthResponse_DECISION_ALLOW, resp.GetDecision(), resp.GetReason())
				require.Equal(t, 1, len(log.find(t, "info", "Allowed")))

				return
			}

			require.Equal(t, auth.AuthResponse_DECISION_DENY, resp.GetDecision())
			require.Contains(t, resp.GetReason(), tt.reason)
			require.Equal(t, 1, len(log.find(t, "info", "Denied")))
			require.Contains(t, log.find(t, "info", "Denied")[0]["reason"], tt.reason,
				"the log carries the reason the proxy gets")
		})
	}
}

// TestPassesOnWhatTheAuthenticatorSays: the authorizer knows nothing about keys,
// so a failure of the authenticator reaches the caller as the authenticator put
// it, and one that does not say what it meant is a failure.
func TestPassesOnWhatTheAuthenticatorSays(t *testing.T) {
	t.Parallel()

	signal := call(workflowService+"SignalWorkflowExecution", &auth.Target{WorkflowId: "loc123/orders-1"}, loc123Key)

	tests := []struct {
		name  string
		authn Authenticator
		req   *auth.AuthRequest
		code  codes.Code
	}{
		{name: "no credential", authn: DummyAuthenticatorForTests, req: call(signal.GetTarget().GetFullName(), signal.GetTarget(), ""), code: codes.Unauthenticated},
		{name: "unknown key", authn: DummyAuthenticatorForTests, req: call(signal.GetTarget().GetFullName(), signal.GetTarget(), "other"), code: codes.Unauthenticated},
		{
			// The worker lifecycle methods check no name, so a key is the only thing
			// standing in front of them.
			name:  "no credential on a worker lifecycle method",
			authn: DummyAuthenticatorForTests,
			req:   call(workflowService+"DescribeNamespace", &auth.Target{Namespace: "default"}, ""),
			code:  codes.Unauthenticated,
		},
		{
			// A backend that cannot be reached is the worker's cue to retry, not to
			// replace its key.
			name:  "an authenticator that is unavailable",
			authn: failingAuthenticator{status.Error(codes.Unavailable, "idp down")},
			req:   signal,
			code:  codes.Unavailable,
		},
		{
			name:  "an error that is not a status is a credential it could not read",
			authn: failingAuthenticator{errors.New("garbled")},
			req:   signal,
			code:  codes.Unauthenticated,
		},
		{
			// Every string starts with "", so accepting this would admit every name.
			name:  "an authenticator that accepts but returns no prefix",
			authn: DummyAuthenticator{loc123Key: ""},
			req:   signal,
			code:  codes.Internal,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			client, log := startServer(t, tt.authn)

			_, err := client.Auth(t.Context(), tt.req)
			require.Equal(t, tt.code, status.Code(err))
			require.Equal(t, 1, len(log.find(t, "warn", "Rejected")))
			require.Empty(t, log.find(t, "info", "Allowed"))
		})
	}
}

// TestAdmitsHealthChecksWithoutAKey: probes and an SDK's first call carry no key,
// and the authenticator is not consulted for them.
func TestAdmitsHealthChecksWithoutAKey(t *testing.T) {
	t.Parallel()

	for _, method := range []string{
		grpc_health_v1.Health_Check_FullMethodName,
		workflowService + "GetSystemInfo",
	} {
		t.Run(method, func(t *testing.T) {
			t.Parallel()

			client, _ := startServer(t, failingAuthenticator{errors.New("must not be asked")})

			resp, err := client.Auth(t.Context(), call(method, nil, ""))
			require.NoError(t, err)
			require.Equal(t, auth.AuthResponse_DECISION_ALLOW, resp.GetDecision())
		})
	}
}

// TestNeverLogsTheKey: a key in a log is a key anyone who reads the log can use.
func TestNeverLogsTheKey(t *testing.T) {
	t.Parallel()

	client, log := startServer(t, DummyAuthenticatorForTests)

	for _, req := range []*auth.AuthRequest{
		call(workflowService+"SignalWorkflowExecution", &auth.Target{WorkflowId: "loc123/orders-1"}, loc123Key),
		call(workflowService+"SignalWorkflowExecution", &auth.Target{WorkflowId: "loc456/orders-1"}, loc123Key),
		call(workflowService+"SignalWorkflowExecution", &auth.Target{WorkflowId: "loc123/orders-1"}, loc123Key+"x"),
	} {
		_, _ = client.Auth(t.Context(), req)
	}

	require.NotContains(t, log.String(), loc123Key)
}

// TestGoodKeyOwnsItsPrefixAndBadKeyIsRefused shows the two halves together, as
// the server runs them: the dummy turns a good key into a prefix, a bad one
// never gets that far, and the prefix is what the authorizer matches workflow
// IDs against.
func TestGoodKeyOwnsItsPrefixAndBadKeyIsRefused(t *testing.T) {
	t.Parallel()

	prefix, err := DummyAuthenticatorForTests.Authenticate(t.Context(), call("", nil, loc1Key))
	require.NoError(t, err)
	require.Equal(t, "loc1/", prefix)

	_, err = DummyAuthenticatorForTests.Authenticate(t.Context(), call("", nil, badKey))
	require.Equal(t, codes.Unauthenticated, status.Code(err))

	client, _ := startServer(t, DummyAuthenticatorForTests)
	signal := func(id, key string) error {
		_, err := client.Auth(t.Context(), call(workflowService+"SignalWorkflowExecution", &auth.Target{WorkflowId: id}, key))

		return err
	}
	verdict := func(id string) auth.AuthResponse_Decision {
		resp, err := client.Auth(t.Context(), call(workflowService+"SignalWorkflowExecution", &auth.Target{WorkflowId: id}, loc1Key))
		require.NoError(t, err)

		return resp.GetDecision()
	}

	require.Equal(t, auth.AuthResponse_DECISION_ALLOW, verdict("loc1/orders-1"))
	require.Equal(t, auth.AuthResponse_DECISION_DENY, verdict("loc123/orders-1"), "loc1 is a prefix of loc123, but not of loc123/")
	require.Equal(t, codes.Unauthenticated, status.Code(signal("loc1/orders-1", badKey)))
}
