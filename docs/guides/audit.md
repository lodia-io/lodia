---
description: "Turn on the Kubernetes audit log of a hosted control plane with a policy, and collect it from the API server's pods."
---

# Record an audit log

Give the cluster a policy, and its API server records every request the policy matches:

```yaml
spec:
  apiServer:
    audit:
      policy:
        rules:
        - level: None
          users: [lodia:operator, lodia:bootstrap, system:konnectivity-server]
        - level: None
          users: [system:anonymous, system:kube-scheduler]
          nonResourceURLs: ["/livez*", "/readyz*"]
        - level: Metadata
          resources:
          - group: ""
            resources: [secrets, configmaps]
          - group: authentication.k8s.io
            resources: [tokenreviews]
        - level: Request
          verbs: [create, update, patch, delete]
        - level: Metadata
```

The first rule that matches a request decides.
Here the first two leave out Lodia's own requests and the health checks.
The third keeps the content of Secrets out of the log, and of `TokenReview`s, which hold live tokens.
Do not record the answers to reads, `RequestResponse`: in our trial that took a third more memory and made large lists 60% slower.

The policy is [Kubernetes' own](https://kubernetes.io/docs/tasks/debug/debug-cluster/audit/), without its `apiVersion` and `kind`.

A change of the policy replaces the API server's pods.

## Where the events go

Into the log of the container `audit`, in every API server pod, one JSON object per line.
[Collect it](logs.md) like any other log.

Each API server pod requests 3 GiB of its node's disk for this.
A LimitRange that sets a smaller limit for `ephemeral-storage` keeps the pod from being created.

## What your collector has to handle

- **Long lines.**
  Let it join the pieces into which the runtime cuts a line, and keep lines of 100 KiB.
  A longer event loses its request and response.
  One whose metadata alone is longer is dropped, and the API server counts it in `apiserver_audit_error_total`.
- **Gaps.**
  A line that starts with `{"kind":"AuditGap"` says that events may be missing, and its `message` says why.
  Alert on it.
- **Repeats.**
  After a restart the last lines may come again.
  Compare whole lines: any client can set the `auditID`.
- **Broken lines.**
  When the container `kube-apiserver` restarts, two events can run together.
  Keep a line that is no JSON, and alert on it and on that restart.

Events of a node's last moments go with the node, also when cluster-autoscaler removes it.

## Who made a request

Go by `user`.
The first entries of `sourceIPs` come from headers that any client can set.
Only the last is where the request came from, and that is mostly a node or the Gateway, not the person.
Behind a load balancer of its own a cluster can [record the caller's address](../install/endpoints.md#the-callers-address).
