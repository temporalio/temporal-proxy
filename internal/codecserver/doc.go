// Package codecserver serves the Temporal codec server HTTP endpoints, so a
// client that reaches a Temporal Service without passing through the gateway
// can still read payloads the proxy sealed.
//
// # Why It Exists
//
// A worker or client connecting through the gateway never sees ciphertext: the
// upstream's forwarder opens inbound payloads whether or not sealing is enabled.
// Two callers do not have that path. The Temporal Cloud UI reaches Cloud
// directly and calls a codec endpoint from the operator's browser, and the
// Temporal CLI run with --codec-endpoint reaches a Temporal Service directly.
// Those two are the audience for this package.
//
// # Routes
//
// POST /encode, POST /decode and POST /download, each also served under a
// leading namespace path segment, because the CLI can substitute the namespace
// into the endpoint URL while the Web UI sends it in an X-Namespace header. A
// known path used with any method but POST answers 405 with an Allow header;
// an unknown path answers 404.
//
// The namespace a request names is resolved as described below. /encode labels
// payloads with the result and /decode compares labels with it, under the same
// binding mode as the gRPC path. Under a strict binding both routes require it.
//
// Requests and responses are protojson-encoded temporal.api.common.v1.Payloads
// with Content-Type application/json. A response carries exactly as many
// payloads as its request, in the same order, which the SDK's remote codec
// client requires. Unknown query parameters are ignored, since the Web UI
// appends preserveStorageRefs to every call.
//
// /download resolves external storage references. This proxy configures no
// external storage and so produces none, and the route reports that rather
// than appearing to retrieve something.
//
// # Codec Identity
//
// The handler applies a [Codecs], in practice
// [go.temporal.io/proxy/internal/proxy.Codecs], which is the
// same value each upstream's forwarder installs as a gRPC client interceptor. A
// payload therefore transforms identically whichever path it travelled,
// because the chain has one construction site rather than two free to drift
// apart.
//
// # Namespace Resolution
//
// A caller sends a bare namespace string with nothing saying which name it is.
// The Cloud UI sends the name the upstream knows, the CLI may send the local
// name, and a UI attached to the source of an upstream's bindingLabelsFrom
// sends that source's name. The handler resolves it with a
// [go.temporal.io/proxy/internal/namespace.Index] built from every upstream's
// namespace binding and the gateway's own routing, so it reaches the identity
// the gRPC path would have used. The key policy comes from the local name, and
// payloads are bound to the label.
//
// A name is read as a wire or label name first, and as a local name in its own
// right only when a routing rule names it or no other reading exists. A name
// that could still mean two namespaces is refused: at startup for every name a
// caller could send for an encryption override, and with a 400 after
// authentication otherwise. A name no upstream claims resolves to itself, since
// nothing the gateway sealed can carry it.
//
// # Security
//
// This surface holds KMS unwrap permission. A reachable /decode without
// authentication is a decryption oracle, and /encode is a sealing oracle,
// which is why configuration refuses an enabled codec server bound beyond
// loopback with no auth block, and refuses auth without TLS on such a bind.
//
// The built-in authenticators validate the caller's credential and ignore the
// target namespace, so a token that passes authorizes every namespace's
// payloads rather than one. Per-namespace decisions require an
// extension-server authorizer.
//
// Every failure answers 4xx. A browser retries a 5xx three times and never
// retries a 4xx, so reporting a misconfiguration as a server error would
// triple its own load. The consequence worth knowing is that the Web UI
// renders a 4xx on /decode as the original sealed payload rather than an
// error, so a rejected token looks like undecoded ciphertext to an operator.
//
// # Thread Safety
//
// [Handler] and the http.Handler it returns are safe for concurrent use, as
// is [Reporter].
package codecserver
