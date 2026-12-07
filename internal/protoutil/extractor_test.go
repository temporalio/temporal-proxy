package protoutil_test

import (
	"errors"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
	commonpb "go.temporal.io/api/common/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	"go.temporal.io/api/workflowservice/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"

	"go.temporal.io/proxy/internal/protoutil"
)

const (
	wfService    = "temporal.api.workflowservice.v1.WorkflowService"
	startMethod  = "/" + wfService + "/StartWorkflowExecution"
	systemMethod = "/" + wfService + "/GetSystemInfo"
)

type (
	errFiles struct{ err error }
	errTypes struct{ err error }
)

func TestExtractorNamespace(t *testing.T) {
	t.Parallel()

	start := mustMarshal(t, &workflowservice.StartWorkflowExecutionRequest{Namespace: "ns-1"})
	system := mustMarshal(t, &workflowservice.GetSystemInfoRequest{})

	tests := []struct {
		name    string
		method  string
		payload []byte
		want    string
	}{
		{name: "namespaced request", method: startMethod, payload: start, want: "ns-1"},
		{name: "system request has no namespace", method: systemMethod, payload: system, want: ""},
		{name: "unknown service", method: "/nope.v1.Service/Method", payload: start, want: ""},
		{name: "name resolves to a non-service", method: "/temporal.api.workflowservice.v1.StartWorkflowExecutionRequest/Method", payload: start, want: ""},
		{name: "unknown method on real service", method: "/" + wfService + "/NoSuchMethod", payload: start, want: ""},
		{name: "malformed method name", method: "no-slashes", payload: start, want: ""},
		{name: "garbage payload", method: startMethod, payload: []byte{0xff, 0xff, 0xff}, want: ""},
		{name: "empty namespace", method: startMethod, payload: mustMarshal(t, &workflowservice.StartWorkflowExecutionRequest{}), want: ""},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			ex := protoutil.NewExtractor(protoregistry.GlobalFiles, protoregistry.GlobalTypes)
			require.Equal(t, tt.want, ex.Namespace(tt.method, tt.payload))
		})
	}
}

func TestExtractorAttributes(t *testing.T) {
	t.Parallel()

	const svc = "/" + wfService + "/"

	wfID := func(id string) *commonpb.WorkflowExecution { return &commonpb.WorkflowExecution{WorkflowId: id} }

	tests := []struct {
		name   string
		method string
		msg    proto.Message
		want   protoutil.Attributes
	}{
		{
			name:   "start names everything",
			method: svc + "StartWorkflowExecution",
			msg: &workflowservice.StartWorkflowExecutionRequest{
				Namespace:    "ns",
				WorkflowId:   "wf-1",
				WorkflowType: &commonpb.WorkflowType{Name: "Checkout"},
				TaskQueue:    &taskqueuepb.TaskQueue{Name: "orders-q"},
			},
			want: protoutil.Attributes{Namespace: "ns", WorkflowID: "wf-1", TaskQueue: "orders-q"},
		},
		{
			name:   "signal with start",
			method: svc + "SignalWithStartWorkflowExecution",
			msg: &workflowservice.SignalWithStartWorkflowExecutionRequest{
				Namespace:    "ns",
				WorkflowId:   "wf-2",
				WorkflowType: &commonpb.WorkflowType{Name: "Checkout"},
				TaskQueue:    &taskqueuepb.TaskQueue{Name: "orders-q"},
			},
			want: protoutil.Attributes{Namespace: "ns", WorkflowID: "wf-2", TaskQueue: "orders-q"},
		},
		{
			name:   "signal holds the ID in workflow_execution",
			method: svc + "SignalWorkflowExecution",
			msg:    &workflowservice.SignalWorkflowExecutionRequest{Namespace: "ns", WorkflowExecution: wfID("wf-3")},
			want:   protoutil.Attributes{Namespace: "ns", WorkflowID: "wf-3"},
		},
		{
			name:   "query holds the ID in execution",
			method: svc + "QueryWorkflow",
			msg:    &workflowservice.QueryWorkflowRequest{Namespace: "ns", Execution: wfID("wf-4")},
			want:   protoutil.Attributes{Namespace: "ns", WorkflowID: "wf-4"},
		},
		{
			name:   "describe holds the ID in execution",
			method: svc + "DescribeWorkflowExecution",
			msg:    &workflowservice.DescribeWorkflowExecutionRequest{Namespace: "ns", Execution: wfID("wf-5")},
			want:   protoutil.Attributes{Namespace: "ns", WorkflowID: "wf-5"},
		},
		{
			name:   "update holds the ID in workflow_execution",
			method: svc + "UpdateWorkflowExecution",
			msg:    &workflowservice.UpdateWorkflowExecutionRequest{Namespace: "ns", WorkflowExecution: wfID("wf-6")},
			want:   protoutil.Attributes{Namespace: "ns", WorkflowID: "wf-6"},
		},
		{
			name:   "completing an Activity by ID names the workflow on the request",
			method: svc + "RespondActivityTaskCompletedById",
			msg:    &workflowservice.RespondActivityTaskCompletedByIdRequest{Namespace: "ns", WorkflowId: "wf-7"},
			want:   protoutil.Attributes{Namespace: "ns", WorkflowID: "wf-7"},
		},
		{
			name:   "completing an Activity by task token names nothing but the namespace",
			method: svc + "RespondActivityTaskCompleted",
			msg:    &workflowservice.RespondActivityTaskCompletedRequest{Namespace: "ns", TaskToken: []byte("t")},
			want:   protoutil.Attributes{Namespace: "ns"},
		},
		{
			name:   "an Activity poll names its task queue",
			method: svc + "PollActivityTaskQueue",
			msg: &workflowservice.PollActivityTaskQueueRequest{
				Namespace: "ns",
				TaskQueue: &taskqueuepb.TaskQueue{Name: "loc123/tasks"},
			},
			want: protoutil.Attributes{Namespace: "ns", TaskQueue: "loc123/tasks"},
		},
		{
			name:   "poll names a task queue and no workflow",
			method: svc + "PollWorkflowTaskQueue",
			msg: &workflowservice.PollWorkflowTaskQueueRequest{
				Namespace: "ns",
				TaskQueue: &taskqueuepb.TaskQueue{Name: "orders-q"},
			},
			want: protoutil.Attributes{Namespace: "ns", TaskQueue: "orders-q"},
		},
		{
			name:   "task queue as a bare name",
			method: svc + "UpdateWorkerBuildIdCompatibility",
			msg:    &workflowservice.UpdateWorkerBuildIdCompatibilityRequest{Namespace: "ns", TaskQueue: "orders-q"},
			want:   protoutil.Attributes{Namespace: "ns", TaskQueue: "orders-q"},
		},
		{
			name:   "request naming only a namespace",
			method: svc + "ListWorkflowExecutions",
			msg:    &workflowservice.ListWorkflowExecutionsRequest{Namespace: "ns", Query: "WorkflowId = 'x'"},
			want:   protoutil.Attributes{Namespace: "ns"},
		},
		{
			name:   "request naming nothing",
			method: systemMethod,
			msg:    &workflowservice.GetSystemInfoRequest{},
			want:   protoutil.Attributes{},
		},
		{
			name:   "signal with no execution set",
			method: svc + "SignalWorkflowExecution",
			msg:    &workflowservice.SignalWorkflowExecutionRequest{Namespace: "ns"},
			want:   protoutil.Attributes{Namespace: "ns"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			ex := protoutil.NewExtractor(protoregistry.GlobalFiles, protoregistry.GlobalTypes)
			require.Equal(t, tt.want, ex.Attributes(tt.method, mustMarshal(t, tt.msg)))
		})
	}

	t.Run("unresolvable input yields nothing", func(t *testing.T) {
		t.Parallel()
		ex := protoutil.NewExtractor(protoregistry.GlobalFiles, protoregistry.GlobalTypes)
		start := mustMarshal(t, &workflowservice.StartWorkflowExecutionRequest{Namespace: "ns", WorkflowId: "wf"})
		require.Equal(t, protoutil.Attributes{}, ex.Attributes("/nope.v1.Service/Method", start))
		require.Equal(t, protoutil.Attributes{}, ex.Attributes(startMethod, []byte{0xff, 0xff, 0xff}))
	})
}

func TestExtractorCaching(t *testing.T) {
	t.Parallel()

	start := mustMarshal(t, &workflowservice.StartWorkflowExecutionRequest{Namespace: "ns-1"})

	t.Run("resolved type is reused", func(t *testing.T) {
		t.Parallel()
		ex := protoutil.NewExtractor(protoregistry.GlobalFiles, protoregistry.GlobalTypes)
		require.Equal(t, "ns-1", ex.Namespace(startMethod, start))
		require.Equal(t, "ns-1", ex.Namespace(startMethod, start), "second lookup uses the cached type")
	})

	t.Run("unknown method stays empty on repeat", func(t *testing.T) {
		t.Parallel()
		ex := protoutil.NewExtractor(protoregistry.GlobalFiles, protoregistry.GlobalTypes)
		require.Equal(t, "", ex.Namespace("/nope.v1.Service/Method", start))
		require.Equal(t, "", ex.Namespace("/nope.v1.Service/Method", start), "a repeated miss must not panic")
	})

	t.Run("only resolved methods are cached", func(t *testing.T) {
		t.Parallel()

		// The gateway calls this before authentication with whatever path the
		// caller sent, so a cached miss would let any caller grow the cache.
		files := &countingFiles{Files: protoregistry.GlobalFiles}
		ex := protoutil.NewExtractor(files, protoregistry.GlobalTypes)

		ex.Namespace(startMethod, start)
		ex.Namespace(startMethod, start)
		require.Equal(t, int64(1), files.n.Load(), "a resolved method is looked up once")

		junk := "/" + wfService + "/NoSuchMethod"
		ex.Namespace(junk, start)
		ex.Namespace(junk, start)
		require.Equal(t, int64(3), files.n.Load(), "a miss is resolved again, so it was not retained")
	})
}

// countingFiles counts descriptor lookups, so a test can tell a cached
// resolution from a repeated one.
type countingFiles struct {
	protoutil.Files
	n atomic.Int64
}

func (f *countingFiles) FindDescriptorByName(name protoreflect.FullName) (protoreflect.Descriptor, error) {
	f.n.Add(1)
	return f.Files.FindDescriptorByName(name)
}

func TestExtractorConsultsInjectedSources(t *testing.T) {
	t.Parallel()

	start := mustMarshal(t, &workflowservice.StartWorkflowExecutionRequest{Namespace: "ns-1"})

	t.Run("files error yields empty", func(t *testing.T) {
		t.Parallel()
		ex := protoutil.NewExtractor(errFiles{err: errors.New("boom")}, protoregistry.GlobalTypes)
		require.Equal(t, "", ex.Namespace(startMethod, start))
	})

	t.Run("types error yields empty", func(t *testing.T) {
		t.Parallel()
		// Real files resolve the service and method; the injected types then
		// fails, so extraction stops there. This proves types is consulted.
		ex := protoutil.NewExtractor(protoregistry.GlobalFiles, errTypes{err: errors.New("boom")})
		require.Equal(t, "", ex.Namespace(startMethod, start))
	})
}

func (f errFiles) FindDescriptorByName(protoreflect.FullName) (protoreflect.Descriptor, error) {
	return nil, f.err
}

func (t errTypes) FindMessageByName(protoreflect.FullName) (protoreflect.MessageType, error) {
	return nil, t.err
}

func mustMarshal(t *testing.T, m proto.Message) []byte {
	t.Helper()
	b, err := proto.Marshal(m)
	require.NoError(t, err)
	return b
}
