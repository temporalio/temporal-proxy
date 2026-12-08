// Package nexushttp serves Standalone Nexus Operations over a supplied API client.
// The caller owns the connection, codecs, and lifecycle.
package nexushttp

import (
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"

	"github.com/google/uuid"
	commonpb "go.temporal.io/api/common/v1"
	"go.temporal.io/api/temporalproto"
	"go.temporal.io/api/workflowservice/v1"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"
)

const defaultMaxRequestBodySize int64 = 4 << 20

// Options are immutable route configuration.
type Options struct {
	Namespace          string
	Identity           string
	MaxRequestBodySize int64
	Logger             *slog.Logger
}

type handler struct {
	service   workflowservice.WorkflowServiceClient
	namespace string
	identity  string
	logger    *slog.Logger
}

// NewHandler serves over service without dialing or applying any payload codec.
// The zero body-size limit uses the connector default.
func NewHandler(service workflowservice.WorkflowServiceClient, options Options) (http.Handler, error) {
	if service == nil {
		return nil, errors.New("WorkflowService client is required")
	}
	if options.Namespace == "" {
		return nil, errors.New("namespace is required")
	}
	if options.MaxRequestBodySize < 0 {
		return nil, errors.New("request body size limit must not be negative")
	}

	h := &handler{
		service:   service,
		namespace: options.Namespace,
		identity:  options.Identity,
		logger:    cmp.Or(options.Logger, slog.Default()),
	}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /operations/{id}", h.startOperation)
	mux.HandleFunc("GET /operations/{id}", h.describeOperation)
	mux.HandleFunc("GET /operations/{id}/poll", h.pollOperation)
	mux.HandleFunc("GET /operations", h.listOperations)
	mux.HandleFunc("GET /operation-count", h.countOperations)
	mux.HandleFunc("POST /operations/{id}/cancel", h.cancelOperation)
	mux.HandleFunc("POST /operations/{id}/terminate", h.terminateOperation)

	return http.MaxBytesHandler(mux, cmp.Or(options.MaxRequestBodySize, defaultMaxRequestBodySize)), nil
}

// Materialize omitted input so the upstream codec can visit it.
func materializeNullInput(request *workflowservice.StartNexusOperationExecutionRequest) {
	if request.Input == nil {
		request.Input = &commonpb.Payload{
			Metadata: map[string][]byte{"encoding": []byte("binary/null")},
		}
	}
}

func requestIDFromHeader(r *http.Request) string {
	requestID := r.Header.Get("Request-Id")
	if requestID == "" {
		return uuid.NewString()
	}
	return requestID
}

func (h *handler) startOperation(w http.ResponseWriter, r *http.Request) {
	query := newRequestQuery(r)
	request := &workflowservice.StartNexusOperationExecutionRequest{}
	if err := decodeProtoBody(r.Body, query, request, false); err != nil {
		h.writeError(w, err)
		return
	}
	request.OperationId = r.PathValue("id")
	if err := validateStartRequest(request); err != nil {
		h.writeError(w, err)
		return
	}

	materializeNullInput(request)
	request.Namespace = h.namespace
	request.Identity = cmp.Or(request.Identity, h.identity)
	request.RequestId = requestIDFromHeader(r)
	response, err := h.service.StartNexusOperationExecution(r.Context(), request)
	if err != nil {
		h.writeError(w, err)
		return
	}
	h.writeProto(w, query, http.StatusCreated, response)
}

func validateStartRequest(request *workflowservice.StartNexusOperationExecutionRequest) error {
	if request.Endpoint == "" || request.Service == "" || request.Operation == "" {
		return newStatusErrorf(http.StatusBadRequest, "endpoint, service, and operation are required")
	}
	if request.OperationId == "" {
		return newStatusErrorf(http.StatusBadRequest, "operation ID is required")
	}
	for _, timeout := range []struct {
		name  string
		value *durationpb.Duration
	}{
		{"scheduleToCloseTimeout", request.ScheduleToCloseTimeout},
		{"scheduleToStartTimeout", request.ScheduleToStartTimeout},
		{"startToCloseTimeout", request.StartToCloseTimeout},
	} {
		if err := validateDuration(timeout.name, timeout.value); err != nil {
			return err
		}
	}
	return nil
}

func validateDuration(name string, value *durationpb.Duration) error {
	if value == nil {
		return nil
	}
	if err := value.CheckValid(); err != nil {
		return newStatusErrorf(http.StatusBadRequest, "invalid %s: %v", name, err)
	}
	if value.AsDuration() < 0 {
		return newStatusErrorf(http.StatusBadRequest, "invalid %s: duration must not be negative", name)
	}
	return nil
}

func (h *handler) describeOperation(w http.ResponseWriter, r *http.Request) {
	query := newRequestQuery(r)
	includeInput, err := query.optBool("includeInput")
	if err != nil {
		h.writeError(w, err)
		return
	}
	includeOutcome, err := query.optBool("includeOutcome")
	if err != nil {
		h.writeError(w, err)
		return
	}
	longPollToken, err := query.optBytes("longPollToken")
	if err != nil {
		h.writeError(w, err)
		return
	}
	response, err := h.service.DescribeNexusOperationExecution(r.Context(), &workflowservice.DescribeNexusOperationExecutionRequest{
		Namespace:      h.namespace,
		OperationId:    r.PathValue("id"),
		RunId:          query.optString("runId"),
		IncludeInput:   includeInput,
		IncludeOutcome: includeOutcome,
		LongPollToken:  longPollToken,
	})
	if err != nil {
		h.writeError(w, err)
		return
	}
	if response == nil {
		h.writeError(w, errors.New("empty describe response from Temporal"))
		return
	}
	h.writeProto(w, query, http.StatusOK, response)
}

func (h *handler) pollOperation(w http.ResponseWriter, r *http.Request) {
	query := newRequestQuery(r)
	waitStage, err := query.optWaitStage("waitStage")
	if err != nil {
		h.writeError(w, err)
		return
	}
	response, err := h.service.PollNexusOperationExecution(r.Context(), &workflowservice.PollNexusOperationExecutionRequest{
		Namespace:   h.namespace,
		OperationId: r.PathValue("id"),
		RunId:       query.optString("runId"),
		WaitStage:   waitStage,
	})
	if err != nil {
		h.writeError(w, err)
		return
	}
	if failure := response.GetFailure(); failure != nil {
		// The connection's codecs, if any, already decoded the failure, so it is
		// converted as-is.
		converted, convertErr := temporalFailureToNexusFailureInPlace(failure)
		if convertErr != nil {
			h.writeError(w, fmt.Errorf("convert operation failure: %w", convertErr))
			return
		}
		h.writeJSON(w, http.StatusFailedDependency, &converted)
		return
	}
	h.writeProto(w, query, http.StatusOK, response)
}

func (h *handler) listOperations(w http.ResponseWriter, r *http.Request) {
	query := newRequestQuery(r)
	pageSize, err := query.optInt32("pageSize")
	if err != nil {
		h.writeError(w, err)
		return
	}
	nextPageToken, err := query.optBytes("nextPageToken")
	if err != nil {
		h.writeError(w, err)
		return
	}
	response, err := h.service.ListNexusOperationExecutions(r.Context(), &workflowservice.ListNexusOperationExecutionsRequest{
		Namespace:     h.namespace,
		PageSize:      pageSize,
		NextPageToken: nextPageToken,
		Query:         query.optString("query"),
	})
	if err != nil {
		h.writeError(w, err)
		return
	}
	h.writeProto(w, query, http.StatusOK, response)
}

func (h *handler) countOperations(w http.ResponseWriter, r *http.Request) {
	query := newRequestQuery(r)
	response, err := h.service.CountNexusOperationExecutions(r.Context(), &workflowservice.CountNexusOperationExecutionsRequest{
		Namespace: h.namespace,
		Query:     query.optString("query"),
	})
	if err != nil {
		h.writeError(w, err)
		return
	}
	h.writeProto(w, query, http.StatusOK, response)
}

func (h *handler) cancelOperation(w http.ResponseWriter, r *http.Request) {
	query := newRequestQuery(r)
	request := &workflowservice.RequestCancelNexusOperationExecutionRequest{}
	if err := decodeProtoBody(r.Body, query, request, true); err != nil {
		h.writeError(w, err)
		return
	}
	request.Namespace = h.namespace
	request.OperationId = r.PathValue("id")
	request.RunId = cmp.Or(request.RunId, query.optString("runId"))
	request.Identity = cmp.Or(request.Identity, h.identity)
	request.RequestId = requestIDFromHeader(r)
	response, err := h.service.RequestCancelNexusOperationExecution(r.Context(), request)
	if err != nil {
		h.writeError(w, err)
		return
	}
	h.writeProto(w, query, http.StatusAccepted, response)
}

func (h *handler) terminateOperation(w http.ResponseWriter, r *http.Request) {
	query := newRequestQuery(r)
	request := &workflowservice.TerminateNexusOperationExecutionRequest{}
	if err := decodeProtoBody(r.Body, query, request, true); err != nil {
		h.writeError(w, err)
		return
	}
	request.Namespace = h.namespace
	request.OperationId = r.PathValue("id")
	request.RunId = cmp.Or(request.RunId, query.optString("runId"))
	request.Identity = cmp.Or(request.Identity, h.identity)
	request.RequestId = requestIDFromHeader(r)
	response, err := h.service.TerminateNexusOperationExecution(r.Context(), request)
	if err != nil {
		h.writeError(w, err)
		return
	}
	h.writeProto(w, query, http.StatusOK, response)
}

func decodeProtoBody(body io.Reader, query requestQuery, message proto.Message, allowEmpty bool) error {
	data, err := io.ReadAll(body)
	if err != nil {
		// Read failures are treated as client errors. The handler is
		// wrapped in http.MaxBytesHandler, so the most likely cause is an oversized body,
		// which is non-retryable. The other realistic cause is an aborted request or an expired read
		// deadline, in which case the connection is already gone and this classification only affects how
		// the error is logged.
		return newStatusErrorf(http.StatusBadRequest, "%v", err)
	}
	if len(data) == 0 && allowEmpty {
		return nil
	}
	// Check property presence before protobuf unmarshaling turns explicit
	// null, empty lists, and empty strings into unset fields. The HTTP schema
	// excludes these properties even though the upstream protobuf knows them.
	var properties map[string]json.RawMessage
	if err := json.Unmarshal(data, &properties); err != nil || properties == nil {
		return newStatusErrorf(http.StatusBadRequest, "request body must be a JSON object")
	}
	excluded := []string{"namespace", "operationId", "operation_id", "requestId", "request_id"}
	if _, start := message.(*workflowservice.StartNexusOperationExecutionRequest); start {
		excluded = append(excluded, "links", "completionCallbacks", "completion_callbacks")
	}
	for _, field := range excluded {
		if _, present := properties[field]; present {
			return newStatusErrorf(http.StatusBadRequest, "%s must not be provided", field)
		}
	}
	unmarshalOptions := temporalproto.CustomJSONUnmarshalOptions{Metadata: query.payloadMetadata()}
	if err := unmarshalOptions.Unmarshal(data, message); err != nil {
		return newStatusErrorf(http.StatusBadRequest, "%v", err)
	}
	return nil
}

func (h *handler) writeProto(w http.ResponseWriter, query requestQuery, statusCode int, message proto.Message) {
	data, err := query.marshalOptions().Marshal(message)
	if err != nil {
		h.writeError(w, fmt.Errorf("marshal response: %w", err))
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(statusCode)
	if _, err := w.Write(append(data, '\n')); err != nil {
		h.logInternalError(fmt.Errorf("write response: %w", err))
	}
}
