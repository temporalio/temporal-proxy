# Fine-grained authorization example

This example confines each location's key to that location's own Workflows and Task Queues. It is an extension server
the proxy asks about every stream it accepts, and it decides from what the call names, not only from who is calling.

## Use case

There are 10,000 physical locations running Activities for Workflows specific to each location, and the locations send
Signals and Updates to those Workflows. Locations are ordinary stores, so the risk of a key leaking or being misused is
high. A key must therefore allow interactions with that location's Workflows and Task Queues only, and must not allow any
bulk operation on the Namespace as a whole, such as listing or counting Workflows.

To avoid looking anything up, the Workflows and Task Queues of a location follow a naming convention: their names start
with the location ID and a delimiter, as in `loc123/orders-1` for a Workflow and `loc123/tasks` for a Task Queue. The
server checks that prefix and rejects a mismatch, so one location's key cannot listen on another's queues or touch
unrelated Workflows. The delimiter matters: without it, `loc1` would be a prefix of `loc123`.

The server takes an allow-list approach. A method is admitted only when it is listed, so anything the policy's author
did not think of, including new Temporal APIs, is refused.

```mermaid
flowchart LR
    subgraph CloudInfrastructure[Cloud Infrastructure]
        subgraph ACME_Infrastructure[ACME Infrastructure]
            ElasticIP[Elastic IP]
            TemporalLoadBalancer[Network Load Balancer: TCP 7233]

            subgraph ProxyEC2Instance1[EC2 Instance 1]
                TemporalProxy1[Temporal Proxy 1]
            end

            subgraph ProxyEC2Instance[EC2 Instances ...]
                TemporalProxyX[Temporal Proxy ...]
            end

            subgraph ProxyEC2InstanceN[EC2 Instance N]
                TemporalProxy2[Temporal Proxy N]
            end

            subgraph WorkflowsRunnerInstance1[Workflow Runner Instances]
                TemporalWorkflowRunner1[Temporal Workflow Worker for NS 1]
                TemporalWorkflowRunnerDots["..."]
                TemporalWorkflowRunnerN[Temporal Workflow Worker for NS N]
            end
        end
        subgraph TemporalInfrastructure[Temporal Infrastructure: 1..N Namespaces]
            TemporalNamespace1[Temporal Namespace 1]
            TemporalNamespaceDots["..."]
            TemporalNamespaceN[Temporal Namespace N]
        end
    end

    

    subgraph Locations[Physical Locations, Stores, Shops: 1..10,000s]
        subgraph Location1[Location 1]
            Location1Activity
        end

        subgraph Location2[Location 2]
            Location2Activity
        end

        LocationDots["... thousands more locations ..."]

        subgraph LocationN[Location 10000]
            LocationNActivity
        end
    end

    Location1Activity <--> ElasticIP
    Location2Activity <--> ElasticIP
    LocationDots <--> ElasticIP
    LocationNActivity <--> ElasticIP
    ElasticIP --> TemporalLoadBalancer
    TemporalLoadBalancer --> TemporalProxy1 & TemporalProxy2
    TemporalProxy1 --> TemporalNamespace1 & TemporalNamespaceN
    TemporalProxy2 --> TemporalNamespace1 & TemporalNamespaceN
    TemporalWorkflowRunner1 --> TemporalNamespace1
    TemporalWorkflowRunnerN --> TemporalNamespaceN
    style CloudInfrastructure fill: yellow
    style TemporalWorkflowRunner1 fill: lightgreen
    style TemporalWorkflowRunnerN fill: lightgreen
    style ACME_Infrastructure fill: orange
    style TemporalInfrastructure fill: lightblue
    style LocationDots fill: none, stroke-dasharray: 4 4
    style TemporalNamespaceDots fill: none, stroke-dasharray: 4 4
    style TemporalWorkflowRunnerDots fill: none, stroke-dasharray: 4 4
    style Locations fill: cyan
```

## How the decision is made

The server is two parts, and the second knows nothing about keys:

- an **authenticator** ([`authenticator.go`](authenticator.go)) validates the credentials a caller
  presented on the `authorization` header, and says what they own: the **prefix** every Workflow ID and Task
  Queue they may reach must start with, delimiter included, such as `loc123/`. It returns an error when the credentials
  are absent or cannot be trusted;
- an **authorizer** ([`authorizer.go`](authorizer.go)) holds the policy. It is handed the prefix and asks
  only whether what a call names starts with it.

For each call the authorizer:

1. admits the gRPC health methods and `GetSystemInfo` without a key, since probes and an SDK's first call carry none;
2. asks the authenticator for the prefix. An error is an authentication failure, answered with an error that keeps its
   code: `Unauthenticated` tells the caller to get a new key, and `Unavailable`, from an identity provider that cannot
   be reached, tells a Worker to retry. A prefix that comes back empty is a fault of the authenticator, since every
   name starts with nothing, and is refused as `Internal`;
3. looks the method up in the allow-list below, and denies anything not on it;
4. for a method that names a Workflow ID or a Task Queue, checks it starts with the prefix.

A denial is `PermissionDenied` to the caller, who is told only that it is not permitted. The reason, which names the
prefix and what the call reached for, is logged and withheld.

### The authenticator is a dummy

The authenticator in this example treats a key as opaque. It looks the key up in a fixed table and returns the prefix
the table gives, or `Unauthenticated` when the key is not in it. The server logs a warning at startup saying so:

| Key | Prefix |
| --- | --- |
| `loc123-key` | `loc123/` |
| `loc1-key` | `loc1/` |
| anything else | rejected |

To replace it, implement `Authenticator` and pass it to `NewFineGrainedAuthorizer` in
[`server/main.go`](server/main.go). A real one validates a real credential, such as a JWT verified against your
identity provider's keys, and takes the prefix from what that credential asserts. Keep the location ID free of the
delimiter: with `/` as the delimiter, `a` would own `a/b/x`, which is also what location `a/b` owns.

### A JWT carrying the location

The table exists only because a key here is opaque. A JWT does not need one: have the identity provider put the
location the token was issued for into a claim, and the authenticator reads the prefix straight off the verified token.

```json
{
  "sub": "pos-terminal-7",
  "location": "loc123",
  "exp": 1767225600
}
```

The authenticator then verifies the signature and the usual claims, reads `location`, and returns it with the delimiter
appended, so `loc123` becomes `loc123/`. The signature covers the claim, so nothing has to be stored on this side, and
a token that expires or is revoked stops granting anything without a deploy. Three things to hold to:

- refuse a token whose claim is missing or empty rather than returning an empty prefix, which the authorizer treats as
  a fault of the authenticator and answers with `Internal`;
- refuse a claim that already contains the delimiter, for the reason above: a location called `a` would otherwise own
  what location `a/b` owns;
- let the claim name one location. A token good for several means the prefix is no longer a single string, and both the
  `Authenticator` signature and the authorizer's checks would have to take a set instead.

### The allow-list

| Method | Must name | Why a location needs it |
| --- | --- | --- |
| `PollActivityTaskQueue` | a Task Queue it owns | the Activity Worker's loop |
| `ShutdownWorker` | a Task Queue it owns | a Worker telling the server it is stopping, for the queue it polled |
| `RecordActivityTaskHeartbeat`, `RespondActivityTaskCompleted`, `RespondActivityTaskFailed`, `RespondActivityTaskCanceled` | nothing the proxy can read | answers to a task, addressed by a task token the proxy cannot read |
| the same four, `...ById` | a Workflow ID it owns | answers to a task addressed by Workflow ID |
| `SignalWorkflowExecution`, `UpdateWorkflowExecution` | a Workflow ID it owns | what a location sends to its own Workflows |
| `DescribeNamespace`, `RecordWorkerHeartbeat` | nothing the proxy can read | the SDK's own Worker lifecycle, called whatever the Worker polls |

Everything else is denied: starting, listing, counting, describing, and terminating Workflows, polls for Workflow Tasks
(those belong to the cloud side), and every HTTP route of the proxy, such as the codec server.

The two Worker lifecycle methods that name no Task Queue are the one widening of that. There is nothing to
prefix-check and a valid key is all that stands in front of them. `DescribeNamespace` is not optional: the
Go SDK reads the Namespace's limits as a Worker starts and gives up when it cannot, so denying it stops a Worker before
its first poll, whatever queue it was pointed at. What they grant is bounded by what they are, a Worker's own
lifecycle, and neither is a way into another location's work. `ShutdownWorker` does name the queue the Worker polled,
so it is checked like a poll: a key cannot shut down a Worker on a queue it does not own.

The Workflow ID and Task Queue the server decides on come from the first request message, which the proxy reads before
it authenticates, so a caller cannot forge them with a header. A call that names neither arrives with them empty, and
empty means unknown: the server denies it rather than reading it as a match.

## Updates must complete on the first call

When an Update has not completed by the time `UpdateWorkflowExecution` returns, the SDK polls for its result with
`PollWorkflowExecutionUpdate`. That request names its Workflow only inside `update_ref`, so it arrives with an empty
Workflow ID and is denied. The Update has already been sent and still runs; the caller's wait for its result fails with
`PermissionDenied`.

## Task tokens are not verified

`RecordActivityTaskHeartbeat` and the `RespondActivityTask...` methods that take a task token are admitted for any valid
key. Temporal OSS task tokens are plain serialized protos with no signature, so the Temporal server cannot tell a token
its own poll handed out from one the caller built. Because Workflow IDs follow a convention, a holder of one
location's key may be able to complete or fail another location's Activity. The extension server never sees inside the
token and cannot close the gap. A deployment that cannot accept this should not admit these methods to store keys.

## Prerequisites

- Go and a checkout of this repository; the proxy and the example both run from source.
- The `temporal` CLI, for the dev server and for making calls.
- No cloud account and no credentials: everything in this example runs on localhost.

## Run it

Open three terminals. The order matters for the proxy: it opens its extension server connection at startup, so the
extension server has to be listening first.

Terminal 1 starts the dev server:

```bash
temporal server start-dev
```

Terminal 2, from `examples`, starts the extension server:

```bash
go run ./authzfine/server
```

Terminal 3, from the repository root, starts the proxy:

```bash
go run ./cmd/proxy serve -c examples/authzfine/config.yaml
```

## Try it

The calls below use the two keys in the dummy's table, `loc123-key` and `loc1-key`.

Starting a Workflow is not something a location may do, so create one directly on the dev server, bypassing the proxy,
as the cloud side would:

```bash
temporal workflow start --address 127.0.0.1:7233 --namespace default \
  --workflow-id loc123/orders-1 --type Checkout --task-queue loc123/tasks
```

Every call below goes through the proxy at `127.0.0.1:7234`.

Location `loc123` signals its own Workflow. It is admitted:

```bash
temporal workflow signal --address 127.0.0.1:7234 --namespace default \
  --grpc-meta "authorization=Bearer loc123-key" \
  --workflow-id loc123/orders-1 --name approve
```

```text
Signal workflow succeeded
```

Location `loc1` signals the same Workflow. Its ID is a prefix of `loc123`, but not followed by the delimiter, so it is
denied:

```bash
temporal workflow signal --address 127.0.0.1:7234 --namespace default \
  --grpc-meta "authorization=Bearer loc1-key" \
  --workflow-id loc123/orders-1 --name approve
```

```text
Error: failed signalling workflow: caller is not permitted
```

Location `loc123` lists the Namespace's Workflows, a bulk operation. It is denied:

```bash
temporal workflow list --address 127.0.0.1:7234 --namespace default \
  --grpc-meta "authorization=Bearer loc123-key"
```

```text
Error: failed listing workflows: caller is not permitted
```

A call with no key is `Unauthenticated`:

```bash
temporal workflow signal --address 127.0.0.1:7234 --namespace default \
  --workflow-id loc123/orders-1 --name approve
```

```text
Error: failed signalling workflow: rpc error: code = Unauthenticated desc = invalid credentials
```

## Run a Worker

The calls above are single requests. A location really runs an Activity Worker, which polls, so
[`worker/main.go`](worker/main.go) is one: it dials the proxy with a location's key on the `authorization` header,
registers one Activity, and polls the queue given to it. It turns the Workflow Worker off, since Workflow Tasks belong
to the cloud side and the policy denies a location polling for them.

From `examples`, point it at the queue its key owns. It starts and polls, and says nothing further because the queue is
idle:

```bash
go run ./authzfine/worker -key loc123-key -queue loc123/tasks
```

```text
polling "loc123/tasks" as "loc123-key" through 127.0.0.1:7234
INFO  Started Worker Namespace default TaskQueue loc123/tasks WorkerID 20961@host@
```

Now point the same key at another location's queue:

```bash
go run ./authzfine/worker -key loc123-key -queue loc1/tasks
```

```text
polling "loc1/tasks" as "loc123-key" through 127.0.0.1:7234
INFO  Started Worker Namespace default TaskQueue loc1/tasks WorkerID 20991@host@
WARN  Failed to poll for task. ... WorkerType ActivityWorker Error caller is not permitted
```

Worth knowing before a key is ever misconfigured in the field: **the Worker starts either way, and a denied poll is a
warning it retries, not a failure it exits on.** The SDK treats `PermissionDenied` from a poll as it treats any poll
error, so a Worker pointed at a queue it does not own stays up and logs that line on every attempt. Nothing reaches it
and nothing crashes, which is safe but quiet: watch for the line, or for a Worker that never receives a task.

The extension server logs the other side of the same poll, once per attempt:

```json
{"level":"info","prefix":"loc123/","method":"/temporal.api.workflowservice.v1.WorkflowService/PollActivityTaskQueue","namespace":"default","workflowID":"","taskQueue":"loc1/tasks","reason":"credentials owning \"loc123/\" do not own task queue \"loc1/tasks\"","message":"Denied"}
```

## Read the log

The extension server's terminal has one line per decision, and the denials say why. The key itself is never logged. The
lines below are abridged: the real ones also carry `component` and `time`, and the list call's denial is logged the
same way.

```json
{"level":"info","prefix":"loc123/","method":"/temporal.api.workflowservice.v1.WorkflowService/SignalWorkflowExecution","namespace":"default","workflowID":"loc123/orders-1","taskQueue":"","message":"Allowed"}
{"level":"info","prefix":"loc1/","method":"/temporal.api.workflowservice.v1.WorkflowService/SignalWorkflowExecution","namespace":"default","workflowID":"loc123/orders-1","taskQueue":"","reason":"credentials owning \"loc1/\" do not own workflow ID \"loc123/orders-1\"","message":"Denied"}
{"level":"warn","method":"/temporal.api.workflowservice.v1.WorkflowService/SignalWorkflowExecution","reason":"no credential presented on authorization","message":"Rejected"}
```

The proxy logs its own line for each refusal too, at warn, with the code and the reason.

## Adapting it

- **Another method.** Add it to the `allowedMethods` table in [`authorizer.go`](authorizer.go) with the
  scope it needs. Check that its request type carries the ID the scope reads: the proxy fills the Workflow ID from a request's
  `workflow_id`, `workflow_execution`, or `execution`, so a method that names its Workflow some other way, such as
  through an `update_ref`, arrives with an empty ID and is denied. See "Updates must complete on the first call".
- **Real keys.** Replace the dummy authenticator, as above. A
  real deployment would also keep keys short-lived, and guard this server: the proxy reaches it in
  plaintext with no credential here, so the key crosses that hop in the clear. The [authorization example](../authz)
  and the [KMS example](../kms) show how.
- **Task tokens.** A call addressed by task token names nothing the server can check, and Temporal OSS does not sign
  task tokens. It is admitted for any valid key, and the gap is described in "Task tokens are not verified" above.
