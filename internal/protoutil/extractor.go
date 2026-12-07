package protoutil

import (
	"strings"
	"sync"

	commonpb "go.temporal.io/api/common/v1"
	taskqueuepb "go.temporal.io/api/taskqueue/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"
)

type (
	// Extractor reads what an encoded gRPC request addresses: its namespace,
	// workflow ID, workflow type, and task queue. It resolves the concrete
	// request message type for a full method name from the descriptor and type
	// registries it was given, decodes the payload into it, and reads each value
	// via the generated accessors. Resolved types are cached per method, so
	// repeat calls for the same method skip the lookup. Construct one with
	// NewExtractor; an Extractor is safe for concurrent use.
	Extractor struct {
		msgs  sync.Map // fullMethod -> protoreflect.MessageType, resolved methods only
		files Files
		types Types
	}

	// Files resolves a descriptor by its fully qualified name. *protoregistry.Files,
	// and in particular protoregistry.GlobalFiles, implements it.
	Files interface {
		FindDescriptorByName(protoreflect.FullName) (protoreflect.Descriptor, error)
	}

	// Types resolves a message type by its fully qualified name. *protoregistry.Types,
	// and in particular protoregistry.GlobalTypes, implements it.
	Types interface {
		FindMessageByName(protoreflect.FullName) (protoreflect.MessageType, error)
	}

	// Attributes is what a request addresses. A field is "" when the request does
	// not carry it, which is the common case: most methods name only some of them.
	Attributes struct {
		Namespace  string
		WorkflowID string
		TaskQueue  string
	}

	// The interfaces below are implemented by the generated request types that
	// carry the value, so a request without it (e.g. GetSystemInfo) implements
	// none of them and yields an empty field. Temporal spells the workflow ID
	// three ways: on the request itself (starts), or inside a WorkflowExecution
	// held as workflow_execution (signals, cancels, terminates, updates) or as
	// execution (queries, describes, history reads).
	namespacer interface{ GetNamespace() string }

	workflowIDer interface{ GetWorkflowId() string }

	workflowExecutioner interface {
		GetWorkflowExecution() *commonpb.WorkflowExecution
	}

	executioner interface {
		GetExecution() *commonpb.WorkflowExecution
	}

	// taskQueuer and taskQueueNamer are the two shapes of a task queue: a message
	// holding a name (most requests), or the bare name (the build ID versioning
	// requests).
	taskQueuer interface{ GetTaskQueue() *taskqueuepb.TaskQueue }

	taskQueueNamer interface{ GetTaskQueue() string }
)

// NewExtractor returns an Extractor that resolves request types using files and
// types. Production callers pass protoregistry.GlobalFiles and
// protoregistry.GlobalTypes; tests may pass fakes. Resolution only succeeds for
// message types registered in the given registries, so the relevant service
// packages (e.g. go.temporal.io/api/workflowservice/v1) must be imported into
// the binary.
func NewExtractor(files Files, types Types) *Extractor {
	return &Extractor{
		files: files,
		types: types,
	}
}

// Namespace returns the namespace carried by an encoded request for fullMethod,
// or the empty string when the method is unknown, the request type carries no
// namespace, or the payload cannot be decoded.
func (e *Extractor) Namespace(fullMethod string, payload []byte) string {
	return e.Attributes(fullMethod, payload).Namespace
}

// Attributes returns what an encoded request for fullMethod addresses, decoding
// the payload once. Every field is empty when the method is unknown or the
// payload cannot be decoded, and each is empty on its own when the request type
// does not carry it.
func (e *Extractor) Attributes(fullMethod string, payload []byte) Attributes {
	mt := e.messageType(fullMethod)
	if mt == nil {
		return Attributes{}
	}

	msg := mt.New().Interface()
	if err := proto.Unmarshal(payload, msg); err != nil {
		return Attributes{}
	}

	return attributesOf(msg)
}

func attributesOf(msg proto.Message) Attributes {
	var a Attributes

	if m, ok := msg.(namespacer); ok {
		a.Namespace = m.GetNamespace()
	}

	switch m := msg.(type) {
	case workflowIDer:
		a.WorkflowID = m.GetWorkflowId()
	case workflowExecutioner:
		a.WorkflowID = m.GetWorkflowExecution().GetWorkflowId()
	case executioner:
		a.WorkflowID = m.GetExecution().GetWorkflowId()
	}

	switch m := msg.(type) {
	case taskQueuer:
		a.TaskQueue = m.GetTaskQueue().GetName()
	case taskQueueNamer:
		a.TaskQueue = m.GetTaskQueue()
	}

	return a
}

// messageType returns the request message type for fullMethod, or nil when it
// cannot be resolved. A resolved type is cached, so the cache holds at most one
// entry per method in the registries. A miss is not: the gateway calls this
// before authentication with whatever path the caller sent, so caching misses
// would let any caller grow the cache, and the process, without bound.
func (e *Extractor) messageType(fullMethod string) protoreflect.MessageType {
	if v, ok := e.msgs.Load(fullMethod); ok {
		return v.(protoreflect.MessageType)
	}

	mt := e.resolveInputType(fullMethod)
	if mt == nil {
		return nil
	}

	actual, _ := e.msgs.LoadOrStore(fullMethod, mt)
	return actual.(protoreflect.MessageType)
}

// resolveInputType looks up the request message type for a "/pkg.Service/Method"
// name via the extractor's Files and Types, returning nil when the name is
// malformed or the service, method, or message type is not resolvable.
func (e *Extractor) resolveInputType(fullMethod string) protoreflect.MessageType {
	trimmed := strings.TrimPrefix(fullMethod, "/")
	slash := strings.LastIndex(trimmed, "/")
	if slash < 0 {
		return nil
	}

	service := trimmed[:slash]
	method := trimmed[slash+1:]

	d, err := e.files.FindDescriptorByName(protoreflect.FullName(service))
	if err != nil {
		return nil
	}

	sd, ok := d.(protoreflect.ServiceDescriptor)
	if !ok {
		return nil
	}

	md := sd.Methods().ByName(protoreflect.Name(method))
	if md == nil {
		return nil
	}

	mt, err := e.types.FindMessageByName(md.Input().FullName())
	if err != nil {
		return nil
	}

	return mt
}
