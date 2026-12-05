// Package nexuscompletion prototypes sealing at a trusted external completion adapter.
package nexuscompletion

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"time"

	"github.com/nexus-rpc/sdk-go/nexus"
	"go.temporal.io/api/common/v1"
	"go.temporal.io/api/failure/v1"
	"go.temporal.io/api/proxy"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"

	"go.temporal.io/proxy/pkg/codec"
	"go.temporal.io/proxy/pkg/crypto"
)

// Invocation is captured by the handler when Temporal dispatches Start.
// The adapter supplies these values from its invocation record, never from the provider result.
type Invocation struct {
	ProducerNamespace string
	Endpoint          string
	CallbackURL       string
	CallbackHeaders   http.Header
	OperationToken    string
	StartTime         time.Time
}

// Prepared holds a completed HTTP message, including its original ciphertext,
// so a retry can resend it without converting or sealing the outcome again.
type Prepared struct {
	url     string
	headers http.Header
	body    []byte
}

// HTTPStatusError reports a completion rejected by the remote listener.
type HTTPStatusError struct{ StatusCode int }

func (e *HTTPStatusError) Error() string {
	return fmt.Sprintf("Nexus completion returned HTTP %d", e.StatusCode)
}

// Prepare seals the application-encoded outcome under the original endpoint key.
// A missing endpoint or seal failure prevents any HTTP request from being built.
func Prepare(ctx context.Context, vault *crypto.Vault, invocation Invocation, result *common.Payload, failed *failure.Failure) (*Prepared, error) {
	if vault == nil {
		return nil, errors.New("completion requires an endpoint vault")
	}
	if invocation.ProducerNamespace == "" || invocation.Endpoint == "" || invocation.OperationToken == "" {
		return nil, errors.New("producer namespace, endpoint and operation token are required")
	}
	u, err := url.Parse(invocation.CallbackURL)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.User != nil {
		return nil, errors.New("completion requires a configured Nexus HTTP callback URL")
	}
	if (result == nil) == (failed == nil) {
		return nil, errors.New("completion requires exactly one result or failure")
	}
	if invocation.CallbackHeaders.Get("Temporal-Callback-Token") == "" {
		return nil, errors.New("completion requires the callback token from Start")
	}
	sealer := codec.NewEncryptor(endpointCipher{ctx: ctx, vault: vault, namespace: invocation.ProducerNamespace, endpoint: invocation.Endpoint})
	seal := func(payloads []*common.Payload) ([]*common.Payload, error) {
		for _, p := range payloads {
			if string(p.GetMetadata()[codec.MetadataEncoding]) == codec.EncryptionEncoding {
				return nil, errors.New("completion payload already has an endpoint envelope")
			}
		}
		return sealer.Encode(payloads)
	}
	headers := invocation.CallbackHeaders.Clone()
	headers.Set("Nexus-Operation-Token", invocation.OperationToken)
	if !invocation.StartTime.IsZero() {
		headers.Set("Nexus-Operation-Start-Time", invocation.StartTime.UTC().Format(http.TimeFormat))
	}
	headers.Set("Nexus-Operation-Close-Time", time.Now().UTC().Format(time.RFC3339Nano))
	var body []byte
	if result != nil {
		var sealed []*common.Payload
		sealed, err = seal([]*common.Payload{result})
		if err != nil {
			return nil, err
		}
		body, err = proto.Marshal(sealed[0])
		headers.Set("Nexus-Operation-State", string(nexus.OperationStateSucceeded))
		headers.Set("Content-Type", "application/x-temporal-payload")
	} else {
		body, err = sealFailure(ctx, failed, seal)
		headers.Set("Nexus-Operation-State", string(nexus.OperationStateFailed))
		headers.Set("Content-Type", "application/json")
	}
	if err != nil {
		return nil, err
	}
	return &Prepared{url: u.String(), headers: headers, body: body}, nil
}

func sealFailure(ctx context.Context, failed *failure.Failure, seal func([]*common.Payload) ([]*common.Payload, error)) ([]byte, error) {
	sealed := proto.CloneOf(failed)
	if err := proxy.VisitPayloads(ctx, sealed, proxy.VisitPayloadsOptions{
		ContextHook: func(ctx context.Context, message proto.Message) (context.Context, error) {
			if f, ok := message.(*failure.Failure); ok {
				if err := codec.EncodeFailure(f); err != nil {
					return ctx, err
				}
				codec.ClearFailureText(f)
			}
			return ctx, nil
		},
		Visitor: func(_ *proxy.VisitPayloadsContext, payloads []*common.Payload) ([]*common.Payload, error) {
			return seal(payloads)
		},
	}); err != nil {
		return nil, err
	}
	// Temporal's Nexus completion handler reconstructs a typed Temporal Failure
	// from this JSON details value, including its nested failure and payloads.
	details, err := protojson.Marshal(sealed)
	if err != nil {
		return nil, err
	}
	return json.Marshal(nexus.Failure{
		Message:  sealed.GetMessage(),
		Metadata: map[string]string{"type": string(sealed.ProtoReflect().Descriptor().FullName())},
		Details:  details,
	})
}

// Send performs one HTTP attempt. The adapter that owns the invocation decides
// when to retry and can retain the prepared message across attempts.
func (p *Prepared) Send(ctx context.Context, client *http.Client) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, p.url, bytes.NewReader(p.body))
	if err != nil {
		return err
	}
	req.Header = p.headers.Clone()
	// The Start callback token belongs to this ingress. Do not resend it to a redirect.
	if client == nil {
		client = http.DefaultClient
	}
	direct := *client
	direct.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	resp, err := direct.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return &HTTPStatusError{StatusCode: resp.StatusCode}
	}
	_, err = io.Copy(io.Discard, resp.Body)
	return err
}

type endpointCipher struct {
	ctx       context.Context
	vault     *crypto.Vault
	namespace string
	endpoint  string
}

func (c endpointCipher) Encrypt(data []byte) (*crypto.Message, error) {
	return c.vault.Seal(c.ctx, c.namespace, data, crypto.WithNexusEndpointKey(c.endpoint))
}

func (endpointCipher) Decrypt(*crypto.Message) ([]byte, error) {
	return nil, errors.New("completion adapter only seals payloads")
}
