package e2e

import (
	"context"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	connector "github.com/temporalio/nexus-connector-inbound-http"
	"go.temporal.io/api/workflowservice/v1"
	"go.temporal.io/sdk/client"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/proto"

	"go.temporal.io/proxy/internal/config"
	"go.temporal.io/proxy/internal/dataplane/dataplanetest"
)

func TestNexusHTTPContractAndClientMetadata(t *testing.T) {
	const namespace = "parity-caller"
	const startBody = `{"endpoint":"endpoint","service":"service","operation":"echo"}`
	routes := []struct {
		verb, path, body, rpc string
		status                int
		response              proto.Message
	}{
		{http.MethodPost, "/operations/op", startBody[:len(startBody)-1] + `,"namespace":null,"operationId":"body-op","requestId":"body-id"}`, workflowservice.WorkflowService_StartNexusOperationExecution_FullMethodName, http.StatusCreated, &workflowservice.StartNexusOperationExecutionResponse{RunId: "run", Started: true}},
		{http.MethodGet, "/operations/op?runId=run", "", workflowservice.WorkflowService_DescribeNexusOperationExecution_FullMethodName, http.StatusOK, &workflowservice.DescribeNexusOperationExecutionResponse{RunId: "run"}},
		{http.MethodGet, "/operations/op/poll?waitStage=Started", "", workflowservice.WorkflowService_PollNexusOperationExecution_FullMethodName, http.StatusOK, &workflowservice.PollNexusOperationExecutionResponse{OperationToken: "token"}},
		{http.MethodGet, "/operations?pageSize=2", "", workflowservice.WorkflowService_ListNexusOperationExecutions_FullMethodName, http.StatusOK, &workflowservice.ListNexusOperationExecutionsResponse{}},
		{http.MethodGet, "/operation-count", "", workflowservice.WorkflowService_CountNexusOperationExecutions_FullMethodName, http.StatusOK, &workflowservice.CountNexusOperationExecutionsResponse{Count: 2}},
		{http.MethodPost, "/operations/op/cancel?runId=run", `{"reason":"stop","namespace":"","operation_id":"body-op","request_id":"body-id"}`, workflowservice.WorkflowService_RequestCancelNexusOperationExecution_FullMethodName, http.StatusAccepted, &workflowservice.RequestCancelNexusOperationExecutionResponse{}},
		{http.MethodPost, "/operations/op/terminate?runId=run", `{"namespace":null,"operationId":"body-op","requestId":"body-id"}`, workflowservice.WorkflowService_TerminateNexusOperationExecution_FullMethodName, http.StatusOK, &workflowservice.TerminateNexusOperationExecutionResponse{}},
	}
	type recordedCall struct {
		method   string
		request  any
		metadata metadata.MD
	}
	calls := make(chan recordedCall, len(routes)+1)
	responses := map[string]proto.Message{
		workflowservice.WorkflowService_RespondNexusTaskCompleted_FullMethodName: &workflowservice.RespondNexusTaskCompletedResponse{},
	}
	for _, route := range routes {
		responses[route.rpc] = route.response
	}
	upstream := grpc.NewServer(grpc.UnaryInterceptor(func(ctx context.Context, req any, info *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
		if response := responses[info.FullMethod]; response != nil {
			md, _ := metadata.FromIncomingContext(ctx)
			calls <- recordedCall{method: info.FullMethod, request: req, metadata: md}
			return proto.Clone(response), nil
		}
		if info.FullMethod == workflowservice.WorkflowService_GetSystemInfo_FullMethodName {
			return &workflowservice.GetSystemInfoResponse{}, nil
		}
		return next(ctx, req)
	}))
	workflowservice.RegisterWorkflowServiceServer(upstream, &workflowservice.UnimplementedWorkflowServiceServer{})
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	go func() { _ = upstream.Serve(lis) }()
	t.Cleanup(upstream.Stop)
	proxy := dataplanetest.Start(t, &config.Config{
		Listen:    config.ListenConfig{HostPort: "127.0.0.1:0", Insecure: true},
		Routing:   config.Routing{DefaultUpstream: "local"},
		Upstreams: config.UpstreamList{{Name: "local", Listen: config.ListenConfig{HostPort: lis.Addr().String(), Insecure: true}}},
		HTTP: config.HTTP{StandaloneNexus: config.StandaloneNexus{
			Listen:     config.ListenConfig{HostPort: "127.0.0.1:0", Insecure: true},
			Connectors: []config.NexusConnector{{Name: "caller", PathPrefix: "/caller", Namespace: namespace, Identity: "mounted"}},
		}},
	})
	standalone, err := connector.NewHandler(t.Context(), connector.Options{
		Connection: connector.ConnectionOptionsFromClientOptions{ClientOptions: &client.Options{
			HostPort: lis.Addr().String(), Namespace: namespace, Identity: "mounted",
		}},
	})
	require.NoError(t, err)
	t.Cleanup(standalone.Close)
	standaloneHTTP := httptest.NewServer(standalone)
	t.Cleanup(standaloneHTTP.Close)
	httpClient := &http.Client{Timeout: 5 * time.Second}
	t.Cleanup(httpClient.CloseIdleConnections)
	httpCall := func(t *testing.T, address, method, path, body string, want int) string {
		t.Helper()
		req, err := http.NewRequestWithContext(t.Context(), method, address+path, strings.NewReader(body))
		require.NoError(t, err)
		req.Header.Set("Request-Id", "header-id")
		req.Header.Set("Client-Name", "http-caller")
		req.Header.Set("Client-Version", "99.9.9")
		res, err := httpClient.Do(req)
		require.NoError(t, err)
		defer func() { _ = res.Body.Close() }()
		data, err := io.ReadAll(res.Body)
		require.NoError(t, err)
		require.Equal(t, want, res.StatusCode, "%s %s: %s", method, path, data)
		return string(data)
	}
	request := func(t *testing.T, method, path, body string, want int) string {
		t.Helper()
		mounted := httpCall(t, "http://"+proxy.NexusHTTPAddr()+"/caller", method, path, body, want)
		direct := httpCall(t, standaloneHTTP.URL, method, path, body, want)
		require.JSONEq(t, direct, mounted)
		return mounted
	}
	readCall := func(t *testing.T) recordedCall {
		t.Helper()
		select {
		case call := <-calls:
			return call
		default:
			t.Fatal("request did not reach WorkflowService")
			return recordedCall{}
		}
	}

	for _, route := range routes {
		t.Run(route.verb+" "+route.path, func(t *testing.T) {
			request(t, route.verb, route.path, route.body, route.status)
			got := readCall(t)
			require.Equal(t, route.rpc, got.method)
			direct := readCall(t)
			require.Equal(t, route.rpc, direct.method)
			require.True(t, proto.Equal(direct.request.(proto.Message), got.request.(proto.Message)), "standalone %v, mount %v", direct.request, got.request)
			require.Equal(t, direct.metadata.Get("client-name"), got.metadata.Get("client-name"))
			require.Equal(t, direct.metadata.Get("client-version"), got.metadata.Get("client-version"))
			require.Equal(t, namespace, got.request.(interface{ GetNamespace() string }).GetNamespace())
			require.Equal(t, []string{"temporal-nexus-connector-inbound-http"}, got.metadata.Get("client-name"))
			require.Equal(t, []string{"0.1.0"}, got.metadata.Get("client-version"))
			if route.verb == http.MethodPost {
				action := got.request.(interface {
					GetOperationId() string
					GetRequestId() string
					GetIdentity() string
				})
				require.Equal(t, "op", action.GetOperationId())
				require.Equal(t, "header-id", action.GetRequestId())
				require.Equal(t, "mounted", action.GetIdentity())
			}
			if start, ok := got.request.(*workflowservice.StartNexusOperationExecutionRequest); ok {
				require.Equal(t, "binary/null", string(start.GetInput().GetMetadata()["encoding"]))
			}
		})
	}
	for _, action := range []string{"", "/cancel", "/terminate"} {
		t.Run("rejects-body-namespace"+action, func(t *testing.T) {
			body := `{"namespace":"different-namespace"}`
			if action == "" {
				body = startBody[:len(startBody)-1] + "," + body[1:]
			}
			response := request(t, http.MethodPost, "/operations/op"+action, body, http.StatusBadRequest)
			require.Contains(t, response, "namespace must not be provided")
			require.Empty(t, calls, "rejected body reached WorkflowService")
		})
	}
	for _, test := range []struct {
		field string
		value string
	}{
		{"completionCallbacks", `[{"nexusHandler":{"taskQueueName":"callbacks","service":"service","operation":"complete"}}]`},
		{"links", `[{"workflowEvent":{"namespace":"parity-caller","workflowId":"workflow"}}]`},
	} {
		t.Run("mount-policy/"+test.field, func(t *testing.T) {
			body := fmt.Sprintf(`%s,%q:%s}`, startBody[:len(startBody)-1], test.field, test.value)
			const path = "/operations/op"
			response := httpCall(t, "http://"+proxy.NexusHTTPAddr()+"/caller", http.MethodPost, path, body, http.StatusBadRequest)
			require.Contains(t, response, test.field+" must not be provided")
			require.Empty(t, calls, "rejected body reached WorkflowService")

			httpCall(t, standaloneHTTP.URL, http.MethodPost, path, body, http.StatusCreated)
			start := readCall(t).request.(*workflowservice.StartNexusOperationExecutionRequest)
			if test.field == "links" {
				require.Len(t, start.GetLinks(), 1)
				require.Equal(t, "workflow", start.GetLinks()[0].GetWorkflowEvent().GetWorkflowId())
			} else {
				require.Len(t, start.GetCompletionCallbacks(), 1)
				require.Equal(t, "callbacks", start.GetCompletionCallbacks()[0].GetNexusHandler().GetTaskQueueName())
			}
		})
	}
	t.Run("worker-route-keeps-worker-identity", func(t *testing.T) {
		ctx := metadata.AppendToOutgoingContext(proxy.Context(), "client-name", "temporal-go", "client-version", "worker-version")
		_, err := proxy.Client().RespondNexusTaskCompleted(ctx, &workflowservice.RespondNexusTaskCompletedRequest{Namespace: namespace})
		require.NoError(t, err)
		got := readCall(t)
		require.Equal(t, []string{"temporal-go"}, got.metadata.Get("client-name"))
		require.Equal(t, []string{"worker-version"}, got.metadata.Get("client-version"))
	})
}
