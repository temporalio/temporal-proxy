package authz_fine_grained

import (
	"context"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"go.temporal.io/proxy/pkg/api/auth/v1"
	"go.temporal.io/proxy/pkg/ext"
)

const credentialHeader = "authorization"

// Authenticator validates the credentials a caller presented and says what they
// own. The authorizer knows nothing about keys: it is handed a prefix and asks
// only whether the Workflow ID or Task Queue a call names starts with it.
//
// Authenticate returns the prefix every Workflow ID and Task Queue the
// credentials may reach must start with, delimiter included, so "loc123/" and
// not "loc123". It returns an error when the credentials are absent or cannot be
// trusted. The error should be a [google.golang.org/grpc/status] error:
// Unauthenticated tells the caller to get new credentials, and Unavailable, for
// an identity provider that cannot be reached, tells a Worker to retry. Any
// other error is reported as Unauthenticated.
//
// A prefix that is empty is an authenticator that failed to say, not a grant of
// everything, and the authorizer refuses it.
//
// Implementations must be safe for concurrent use.
type Authenticator interface {
	Authenticate(ctx context.Context, req *auth.AuthRequest) (prefix string, err error)
}

// The keys the example accepts. They are named so that the tests and
// DummyAuthenticatorForTests cannot drift apart.
const (
	loc123Key = "loc123-key"
	loc1Key   = "loc1-key"
)

// DummyAuthenticator stands in for a real authenticator: a fixed table of the
// keys that are good, each mapped to the prefix it owns. A key is opaque, and is
// looked up as it is. Replace it with one that validates a real credential, such
// as a JWT checked against your identity provider's keys, and takes the prefix
// from what that credential asserts.
//
// A JWT is the common case, and it needs no table at all. Have the identity
// provider mint a claim naming the location the token was issued for:
//
//	{"sub": "pos-terminal-7", "location": "loc123", "exp": 1767225600}
//
// Verify the signature and the usual claims, read that one claim, and return it
// with the delimiter appended, so "loc123" becomes "loc123/". The claim can be
// trusted because the signature covers it, nothing has to be stored on this
// side, and a token that expires or is revoked stops granting anything on its
// own. Two things to hold to: refuse a token whose claim is missing or empty
// rather than returning "", which the authorizer reads as a fault of this code;
// and refuse one whose claim already contains the delimiter, since a location
// called "a" would otherwise own "a/b/x", which is what location "a/b" owns.
type DummyAuthenticator map[string]string

// DummyAuthenticatorForTests is the table the tests use, and the one the
// example's server runs with.
var DummyAuthenticatorForTests = DummyAuthenticator{
	loc123Key: "loc123/",
	loc1Key:   "loc1/",
}

// Authenticate implements [Authenticator].
func (d DummyAuthenticator) Authenticate(_ context.Context, req *auth.AuthRequest) (string, error) {
	// Already an Unauthenticated status error, so it is returned as it is.
	key, err := ext.BearerToken(req, credentialHeader)
	if err != nil {
		return "", err
	}

	prefix, ok := d[key]
	if !ok {
		return "", status.Error(codes.Unauthenticated, "key rejected: unknown key")
	}

	return prefix, nil
}
