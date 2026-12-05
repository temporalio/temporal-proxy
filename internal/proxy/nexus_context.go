package proxy

import (
	"context"
	"slices"

	command "go.temporal.io/api/command/v1"
	"go.temporal.io/api/common/v1"
	"go.temporal.io/api/nexus/v1"
	update "go.temporal.io/api/update/v1"
	"go.temporal.io/api/workflowservice/v1"
	"google.golang.org/protobuf/proto"
)

type nexusPayloadKey struct{}

type nexusPayloadContext struct {
	endpoint string
	targets  []proto.Message
}

type propagatedNexusContext interface {
	GetPropagatedNexusSerializationContext() *nexus.PropagatedSerializationContext
}

func withNexusPayloads(ctx context.Context, endpoint string, targets ...proto.Message) context.Context {
	if endpoint == "" {
		return ctx
	}
	return context.WithValue(ctx, nexusPayloadKey{}, nexusPayloadContext{endpoint: endpoint, targets: targets})
}

func nexusEndpointFromContext(ctx context.Context, payloads []*common.Payload) string {
	current, _ := ctx.Value(nexusPayloadKey{}).(nexusPayloadContext)
	if len(current.targets) > 0 && (len(payloads) != 1 || !slices.Contains(current.targets, proto.Message(payloads[0]))) {
		return ""
	}
	return current.endpoint
}

func markPayloadContext(ctx context.Context, msg proto.Message) (context.Context, error) {
	ctx, err := markCrossing(ctx, msg)
	if err != nil {
		return ctx, err
	}

	current, _ := ctx.Value(nexusPayloadKey{}).(nexusPayloadContext)
	if slices.Contains(current.targets, msg) {
		return withNexusPayloads(ctx, current.endpoint), nil
	}

	switch m := msg.(type) {
	case *workflowservice.StartNexusOperationExecutionRequest:
		ctx = withNexusPayloads(ctx, m.GetEndpoint(), m.GetInput())
	case *command.ScheduleNexusOperationCommandAttributes:
		ctx = withNexusPayloads(ctx, m.GetEndpoint())
	case *nexus.Request:
		ctx = withNexusPayloads(ctx, m.GetEndpoint(), m.GetStartOperation())
	case *update.Rejection:
		ctx = withNexusPayloads(ctx, m.GetRejectedRequest().GetPropagatedNexusSerializationContext().GetEndpoint(), m.GetFailure())
	case *workflowservice.RespondNexusTaskCompletedRequest,
		*workflowservice.RespondNexusTaskFailedRequest,
		*command.CompleteWorkflowExecutionCommandAttributes,
		*command.FailWorkflowExecutionCommandAttributes,
		*command.CancelWorkflowExecutionCommandAttributes,
		*update.Response,
		*workflowservice.RespondActivityTaskCompletedRequest,
		*workflowservice.RespondActivityTaskCompletedByIdRequest,
		*workflowservice.RespondActivityTaskFailedRequest,
		*workflowservice.RespondActivityTaskFailedByIdRequest,
		*workflowservice.RespondActivityTaskCanceledRequest,
		*workflowservice.RespondActivityTaskCanceledByIdRequest,
		*workflowservice.RecordActivityTaskHeartbeatRequest,
		*workflowservice.RecordActivityTaskHeartbeatByIdRequest:
		ctx = withNexusPayloads(ctx, m.(propagatedNexusContext).GetPropagatedNexusSerializationContext().GetEndpoint())
	}

	return ctx, nil
}
