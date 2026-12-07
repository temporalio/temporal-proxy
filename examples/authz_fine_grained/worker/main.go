// Command worker is an Activity Worker standing in for one of the locations: it
// connects through the proxy with a location's key and polls one task queue.
//
// It exists to show what the policy in ../authorizer.go does to a real
// [go.temporal.io/sdk/worker], rather than to the hand-built requests the tests
// put to the extension server. Point it at a queue the key owns and it polls.
// Point it at another location's queue and the proxy refuses, so the output is
// what an operator sees when a key and a queue do not match.
//
// It registers one Activity and no Workflows, and turns the Workflow Worker off:
// Workflow Tasks belong to the cloud side, and the policy denies a location
// polling for them.
package main

import (
	"context"
	"flag"
	"log"

	"go.temporal.io/sdk/client"
	"go.temporal.io/sdk/worker"
)

// bearer puts a location's key on every request the SDK sends, which is where
// the proxy reads it from.
type bearer string

func (b bearer) GetHeaders(context.Context) (map[string]string, error) {
	return map[string]string{"authorization": "Bearer " + string(b)}, nil
}

// Checkout is the Activity the Worker offers. The example never runs one: what
// is being shown is the poll, which is refused before any task is handed out.
func Checkout(_ context.Context, order string) (string, error) {
	log.Printf("ran Checkout for %q", order)

	return "done " + order, nil
}

func main() {
	address := flag.String("address", "127.0.0.1:7234", "the proxy's gateway")
	namespace := flag.String("namespace", "default", "namespace to poll in")
	key := flag.String("key", "loc123-key", "the location's key, presented on the authorization header")
	queue := flag.String("queue", "loc123/tasks", "task queue to poll")
	flag.Parse()

	c, err := client.Dial(client.Options{
		HostPort:  *address,
		Namespace: *namespace,
		// The key goes on every request the SDK sends; the dev server and the
		// proxy both serve plaintext here, so there is no TLS to configure.
		HeadersProvider: bearer(*key),
	})
	if err != nil {
		log.Fatalf("failed connecting to %s: %v", *address, err)
	}
	defer c.Close()

	w := worker.New(c, *queue, worker.Options{DisableWorkflowWorker: true})
	w.RegisterActivity(Checkout)

	log.Printf("polling %q as %q through %s", *queue, *key, *address)

	if err := w.Run(worker.InterruptCh()); err != nil {
		log.Fatalf("worker stopped: %v", err)
	}
}
