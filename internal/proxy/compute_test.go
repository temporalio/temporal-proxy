package proxy_test

import (
	"context"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
	"go.temporal.io/api/common/v1"
	"go.temporal.io/api/compute/v1"
	"go.temporal.io/api/deployment/v1"
	workflowservice "go.temporal.io/api/workflowservice/v1"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"

	"go.temporal.io/proxy/internal/config"
	"go.temporal.io/proxy/internal/proxy"
	"go.temporal.io/proxy/pkg/codec"
)

// TestCodecInterceptorLeavesComputeDetails shows the details of a compute
// provider and scaler reach the upstream as the client sent them, neither
// compressed nor sealed, while every other payload in the same message is both,
// and come back untouched. Exempting them by type instead of by parent, or only
// from the encryptor, fails it.
func TestCodecInterceptorLeavesComputeDetails(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// msg returns the message to send, the compute details it carries, and
		// any other payloads it carries.
		msg func() (proto.Message, func(proto.Message) []*common.Payload, func(proto.Message) []*common.Payload)
	}{
		{
			name: "CreateWorkerDeploymentVersion",
			msg: func() (proto.Message, func(proto.Message) []*common.Payload, func(proto.Message) []*common.Payload) {
				req := &workflowservice.CreateWorkerDeploymentVersionRequest{ComputeConfig: computeConfig()}
				return req, func(m proto.Message) []*common.Payload {
					return groupDetails(m.(*workflowservice.CreateWorkerDeploymentVersionRequest).GetComputeConfig().GetScalingGroups()["g"])
				}, noPayloads
			},
		},
		{
			name: "UpdateWorkerDeploymentVersionComputeConfig",
			msg: func() (proto.Message, func(proto.Message) []*common.Payload, func(proto.Message) []*common.Payload) {
				req := &workflowservice.UpdateWorkerDeploymentVersionComputeConfigRequest{
					ComputeConfigScalingGroups: map[string]*compute.ComputeConfigScalingGroupUpdate{
						"g": {ScalingGroup: computeConfig().GetScalingGroups()["g"]},
					},
				}
				return req, func(m proto.Message) []*common.Payload {
					r := m.(*workflowservice.UpdateWorkerDeploymentVersionComputeConfigRequest)
					return groupDetails(r.GetComputeConfigScalingGroups()["g"].GetScalingGroup())
				}, noPayloads
			},
		},
		{
			name: "ValidateWorkerDeploymentVersionComputeConfig",
			msg: func() (proto.Message, func(proto.Message) []*common.Payload, func(proto.Message) []*common.Payload) {
				req := &workflowservice.ValidateWorkerDeploymentVersionComputeConfigRequest{
					ComputeConfigScalingGroups: map[string]*compute.ComputeConfigScalingGroupUpdate{
						"g": {ScalingGroup: computeConfig().GetScalingGroups()["g"]},
					},
				}
				return req, func(m proto.Message) []*common.Payload {
					r := m.(*workflowservice.ValidateWorkerDeploymentVersionComputeConfigRequest)
					return groupDetails(r.GetComputeConfigScalingGroups()["g"].GetScalingGroup())
				}, noPayloads
			},
		},
		{
			name: "compute details next to version metadata",
			msg: func() (proto.Message, func(proto.Message) []*common.Payload, func(proto.Message) []*common.Payload) {
				msg := &workflowservice.DescribeWorkerDeploymentVersionResponse{
					WorkerDeploymentVersionInfo: &deployment.WorkerDeploymentVersionInfo{
						Metadata:      &deployment.VersionMetadata{Entries: map[string]*common.Payload{"owner": compressiblePayload()}},
						ComputeConfig: computeConfig(),
					},
				}
				info := func(m proto.Message) *deployment.WorkerDeploymentVersionInfo {
					return m.(*workflowservice.DescribeWorkerDeploymentVersionResponse).GetWorkerDeploymentVersionInfo()
				}
				return msg, func(m proto.Message) []*common.Payload {
						return groupDetails(info(m).GetComputeConfig().GetScalingGroups()["g"])
					}, func(m proto.Message) []*common.Payload {
						return []*common.Payload{info(m).GetMetadata().GetEntries()["owner"]}
					}
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			interceptor := computeTestInterceptor(t)
			req, details, others := tt.msg()
			want := proto.Clone(req)

			invoker := func(_ context.Context, _ string, sent, resp any, _ *grpc.ClientConn, _ ...grpc.CallOption) error {
				for i, p := range details(sent.(proto.Message)) {
					require.Truef(t, proto.Equal(details(want)[i], p), "compute details %d changed on the way out", i)
				}
				for _, p := range others(sent.(proto.Message)) {
					require.Equal(t, codec.EncryptionEncoding, string(p.GetMetadata()[codec.MetadataEncoding]))
				}

				proto.Merge(resp.(proto.Message), sent.(proto.Message))
				return nil
			}

			ctx := withIdentity(t.Context(), "orders", "orders", "orders")
			resp := req.ProtoReflect().New().Interface()
			require.NoError(t, interceptor(ctx, "/svc/Method", req, resp, nil, invoker))
			require.True(t, proto.Equal(want, resp), "the response differs from what the client sent")
		})
	}
}

// TestCodecInterceptorLeavesInboundComputeDetails shows compute details coming
// back from the upstream are left as they are, even when they look sealed, while
// the version metadata next to them is opened.
func TestCodecInterceptorLeavesInboundComputeDetails(t *testing.T) {
	t.Parallel()

	interceptor := computeTestInterceptor(t)
	metadata := testPayload("json/plain", `"team-a"`)
	sealedDetails := sealedPayload(t, testPayload("json/plain", `{"region":"us-east-1"}`))

	invoker := func(_ context.Context, _ string, _, resp any, _ *grpc.ClientConn, _ ...grpc.CallOption) error {
		cfg := computeConfig()
		cfg.GetScalingGroups()["g"].GetProvider().Details = proto.CloneOf(sealedDetails)
		resp.(*workflowservice.DescribeWorkerDeploymentVersionResponse).WorkerDeploymentVersionInfo = &deployment.WorkerDeploymentVersionInfo{
			Metadata:      &deployment.VersionMetadata{Entries: map[string]*common.Payload{"owner": sealedPayload(t, metadata)}},
			ComputeConfig: cfg,
		}
		return nil
	}

	ctx := withIdentity(t.Context(), "orders", "orders", "orders")
	resp := &workflowservice.DescribeWorkerDeploymentVersionResponse{}
	require.NoError(t, interceptor(ctx, "/svc/Describe", &workflowservice.DescribeWorkerDeploymentVersionRequest{}, resp, nil, invoker))

	info := resp.GetWorkerDeploymentVersionInfo()
	require.True(t, proto.Equal(metadata, info.GetMetadata().GetEntries()["owner"]), "metadata was not opened")
	require.True(t, proto.Equal(sealedDetails, info.GetComputeConfig().GetScalingGroups()["g"].GetProvider().GetDetails()),
		"compute details were changed on the way in")
}

// computeTestInterceptor returns an interceptor that compresses with snappy and
// seals every payload it is allowed to.
func computeTestInterceptor(t *testing.T) grpc.UnaryClientInterceptor {
	t.Helper()

	interceptor, err := proxy.CodecInterceptor(proxy.CodecOptions{
		DecodeLimiter: testLimiter(),
		ResponseLimit: testResponseLimit,
		Vault:         &fakeVault{},
		Encrypt:       true,
		Reporter:      newTestReporter(t),
		Compression: preparedCompression(t, config.Compression{
			Enabled: true,
			Default: &config.CompressionPolicy{Algorithm: config.CompressionSnappy},
		}),
		CompressionReporter: newCompressionReporter(prometheus.NewRegistry()),
	})
	require.NoError(t, err)

	return interceptor
}

// computeConfig returns a config with one scaling group whose provider and
// scaler details are large enough that the proxy would compress them.
func computeConfig() *compute.ComputeConfig {
	return &compute.ComputeConfig{ScalingGroups: map[string]*compute.ComputeConfigScalingGroup{
		"g": {
			Provider: &compute.ComputeProvider{Type: "aws-lambda", Details: compressiblePayload()},
			Scaler:   &compute.ComputeScaler{Type: "default", Details: compressiblePayload()},
		},
	}}
}

// groupDetails returns the provider and scaler details of g.
func groupDetails(g *compute.ComputeConfigScalingGroup) []*common.Payload {
	return []*common.Payload{g.GetProvider().GetDetails(), g.GetScaler().GetDetails()}
}

func noPayloads(proto.Message) []*common.Payload { return nil }
