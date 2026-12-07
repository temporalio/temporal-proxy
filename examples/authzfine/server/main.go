// Command server is an extension server implementing api.auth.v1.AuthService
// that confines each location's key to that location's own workflows and task
// queues. It answers one RPC per stream the proxy accepts.
//
// The work is split in two, in the package one directory up. An authenticator
// (authenticator.go) validates the credentials a caller presented and says what
// they own, as a prefix. The authorizer (authorizer.go) holds the policy: a
// call is admitted only when its method is on a short allow-list and the
// workflow ID or task queue it names starts with that prefix. Everything else
// is denied, bulk operations on the namespace included.
//
// The authenticator here is a dummy: a fixed table of opaque keys, for trying
// the policy out. It must be replaced before this server faces anything real. See ../authenticator.go.
//
// The gRPC surface, graceful shutdown, and signal handling all come from
// [go.temporal.io/proxy/pkg/ext]: authorizer's Authenticate satisfies [ext.Auth],
// and [ext.Serve] does the rest.
//
// The proxy reaches this server in plaintext with no credential of its own, which
// keeps the setup at nothing. It also means a key crosses that hop in the clear
// and anyone who reaches this port can ask it for verdicts. The authz and kms
// examples show how to guard it.
package main

import (
	"context"
	"flag"

	"go.temporal.io/proxy/examples/authzfine"
	"go.temporal.io/proxy/pkg/ext"
	"go.temporal.io/proxy/pkg/logger"
	"go.temporal.io/proxy/pkg/logger/tag"
)

func main() {
	listen := flag.String("listen", "127.0.0.1:9445", "address to serve on")
	flag.Parse()

	log := logger.Default().With(tag.Component("examples"))

	log.Warn("Using the dummy authenticator: a fixed table of opaque keys. " +
		"Replace it before this faces anything real.")

	// The keys the README uses, each mapped to the prefix it owns.
	authz := authzfine.DummyAuthenticator{
		"loc123-key": "loc123/",
		"loc1-key":   "loc1/",
	}

	if err := ext.Serve(
		context.Background(),
		ext.WithAddr(*listen),
		ext.WithAuth(authzfine.NewFineGrainedAuthorizer(authz, log)),
		ext.WithLogger(log),
	); err != nil {
		log.Fatal("Failed to start server", tag.Error(err))
	}
}
