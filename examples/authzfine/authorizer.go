package authzfine

import (
	"cmp"
	"context"
	"fmt"
	"strings"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"go.temporal.io/proxy/pkg/api/auth/v1"
	"go.temporal.io/proxy/pkg/ext"
	"go.temporal.io/proxy/pkg/logger"
	"go.temporal.io/proxy/pkg/logger/tag"
)

const workflowService = "/temporal.api.workflowservice.v1.WorkflowService/"

// scope is what a location's key must own for a method to be admitted.
type scope int

const (
	// scopeTaskToken methods name nothing the proxy can read: the request
	// carries a task token. Temporal OSS does not sign task tokens, so a token
	// proves nothing about who built it, and a valid key is all there is to
	// check. This is a known gap; see the README.
	scopeTaskToken scope = iota
	// scopeQueue methods name a task queue, which must start with the location ID.
	scopeQueue
	// scopeWorkflow methods name a workflow ID, which must start with the location
	// ID.
	scopeWorkflow
	// scopeNamespace methods name neither a workflow nor a queue: they are the
	// SDK's own worker lifecycle, which every worker calls whatever it polls.
	// There is nothing to check a prefix against, so a valid key is all there is.
	scopeNamespace
)

// allowedMethods is the whole policy: the methods a location may call, and what
// each must name. It is an allow-list. A method absent from it is denied, so a
// new Temporal API, or one this table's author did not think of, is refused
// rather than admitted: a store's key can start, list, describe, or terminate
// nothing.
//
// What is here is what a location needs to run Activities for its own workflows
// and to signal and update them. Add a method to widen it, and check that the
// request type carries the ID the scope reads: [ext]'s Target is filled from the
// request's workflow_id, workflow_execution, or execution, and a method that
// names its workflow some other way, such as through an update_ref, arrives with
// an empty workflow ID and is denied. PollWorkflowExecutionUpdate is that case,
// which is why an Update must complete on the first call.
var allowedMethods = map[string]scope{
	// An Activity worker's loop. The poll names the queue; what it hands out is
	// answered with a task token.
	workflowService + "PollActivityTaskQueue":        scopeQueue,
	workflowService + "RecordActivityTaskHeartbeat":  scopeTaskToken,
	workflowService + "RespondActivityTaskCompleted": scopeTaskToken,
	workflowService + "RespondActivityTaskFailed":    scopeTaskToken,
	workflowService + "RespondActivityTaskCanceled":  scopeTaskToken,

	// The same answers, when an Activity is addressed by workflow ID instead of
	// task token.
	workflowService + "RecordActivityTaskHeartbeatById":  scopeWorkflow,
	workflowService + "RespondActivityTaskCompletedById": scopeWorkflow,
	workflowService + "RespondActivityTaskFailedById":    scopeWorkflow,
	workflowService + "RespondActivityTaskCanceledById":  scopeWorkflow,

	// What a location sends to its own workflows.
	workflowService + "SignalWorkflowExecution": scopeWorkflow,
	workflowService + "UpdateWorkflowExecution": scopeWorkflow,

	// What the Go SDK's worker calls around its polls, for any task queue. The
	// first is not optional: the SDK reads the namespace's limits as the worker
	// starts and gives up when it cannot, so denying it stops a worker before it
	// polls anything. Neither of the first two names a workflow or a queue, so
	// what they grant is bounded by what they are: a worker's own lifecycle, not a
	// way into another location's work. A shutdown names the queue the worker
	// polls, so it is held to the location's own queues.
	workflowService + "DescribeNamespace":     scopeNamespace,
	workflowService + "RecordWorkerHeartbeat": scopeNamespace,
	workflowService + "ShutdownWorker":        scopeQueue,
}

// Authorizer is the policy. It owns no keys and verifies nothing: the
// authenticator says what the credentials own, and the authorizer holds the
// allow-list and checks what a call names against it.
type Authorizer struct {
	authn Authenticator
	log   logger.Logger
}

// NewFineGrainedAuthorizer returns an Authorizer that decides with the prefix
// authn gives for a call's credentials, and logs each decision to log.
func NewFineGrainedAuthorizer(authn Authenticator, log logger.Logger) *Authorizer {
	return &Authorizer{authn: authn, log: log}
}

// Authenticate decides whether the caller behind a stream may make the call.
//
// The two kinds of failure answer differently. Credentials the authenticator
// rejects are an authentication failure, returned as an error so its code
// reaches the caller: Unauthenticated tells it to get new ones. Credentials that
// are accepted and then ask for something outside what they own are an
// authorization failure, answered [ext.Deny]: others like them will not help.
//
// The reason of a denial names the prefix and what the call reached for. The
// proxy logs it and withholds it from the caller, so it may say more than a
// refused caller should be told. This server logs the same line, and never the
// credentials.
func (a *Authorizer) Authenticate(ctx context.Context, req *auth.AuthRequest) (*auth.AuthResponse, error) {
	t := req.GetTarget()
	method := t.GetFullName()

	// Probes and an SDK's first call carry no key, and refusing them makes the
	// proxy look unhealthy and a client fail at dial rather than on its first real
	// call. They name nothing a location could misuse.
	if ext.IsHealthCheckMethod(method) {
		return ext.Allow(), nil
	}

	prefix, err := a.authn.Authenticate(ctx, req)
	if err != nil {
		// A status error keeps its code, so an authenticator can say
		// Unavailable. Any other error is a credential it could not make sense
		// of.
		if _, ok := status.FromError(err); !ok {
			err = status.Error(codes.Unauthenticated, err.Error())
		}

		a.logRejection(method, status.Convert(err).Message())

		return nil, err
	}

	// An authenticator that says nothing would otherwise make every name pass
	// the prefix check, since every string starts with "". It has failed, and
	// the fault is the server's rather than the caller's.
	if prefix == "" {
		a.logRejection(method, "the authenticator accepted the credentials but returned no prefix")

		return nil, status.Error(codes.Internal, "authenticator returned no prefix")
	}

	if reason := a.denyReason(prefix, t); reason != "" {
		a.logDecision("Denied", prefix, t, reason)

		return ext.Deny(reason), nil
	}

	a.logDecision("Allowed", prefix, t, "")

	return ext.Allow(), nil
}

// denyReason returns why credentials owning prefix may not make the call target
// describes, or "" when they may.
func (a *Authorizer) denyReason(prefix string, t *auth.Target) string {
	method := t.GetFullName()

	rule, ok := allowedMethods[method]
	if !ok {
		// Also the answer for an HTTP request to one of the proxy's route groups,
		// which has no full method: a store has no business at the codec server.
		return fmt.Sprintf("credentials owning %q may not call %q", prefix, cmp.Or(method, "an HTTP route"))
	}

	switch rule {
	case scopeQueue:
		return ownership(prefix, "task queue", t.GetTaskQueue())
	case scopeWorkflow:
		return ownership(prefix, "workflow ID", t.GetWorkflowId())
	default:
		// scopeTaskToken and scopeNamespace: nothing named, nothing to check.
		return ""
	}
}

// ownership reports whether name, a workflow ID or task queue, starts with
// prefix, which carries the delimiter. The delimiter is what keeps "loc1/" from
// owning "loc123/orders". An empty name is unknown rather than a name that
// matches, so it is denied.
func ownership(prefix, kind, name string) string {
	if name == "" {
		return fmt.Sprintf("credentials owning %q: the call names no %s", prefix, kind)
	}

	if !strings.HasPrefix(name, prefix) {
		return fmt.Sprintf("credentials owning %q do not own %s %q", prefix, kind, name)
	}

	return ""
}

func (a *Authorizer) logDecision(decision, prefix string, t *auth.Target, reason string) {
	tags := []tag.Tag{
		tag.String("prefix", prefix),
		tag.String("method", t.GetFullName()),
		tag.String("namespace", t.GetNamespace()),
		tag.String("workflowID", t.GetWorkflowId()),
		tag.String("taskQueue", t.GetTaskQueue()),
	}

	if reason != "" {
		tags = append(tags, tag.String("reason", reason))
	}

	a.log.Info(decision, tags...)
}

func (a *Authorizer) logRejection(method, reason string) {
	a.log.Warn("Rejected", tag.String("method", method), tag.String("reason", reason))
}
