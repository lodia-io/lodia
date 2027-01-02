---
description: "Let pods of a hosted cluster take roles in AWS, Google Cloud, Azure or Vault without keys: a public ServiceAccount issuer."
---

# Workload identity

Pods can use the roles of a cloud, or of Vault, without a key in a Secret.
The cloud checks the token of the pod's ServiceAccount, and for that it has to read the cluster's public keys at a public address.
Lodia serves them.

## Once, for the platform

1. Choose a URL and keep it for good, such as `https://oidc.example.com`.
   It becomes part of every cluster's identity, and a change breaks what the clouds trust.
2. Set it in the chart's values:

    ```yaml
    discovery:
      url: https://oidc.example.com
    ```

    The chart then runs a small server in the namespace `lodia-discovery`.

3. Send the URL there: to port 80 of the Service `lodia-discovery`, through your Ingress or Gateway.
   End TLS there, and leave the path as it is.
   The proxy's idle timeout has to be under 620 seconds, and its health check goes to `/readyz` on port [8081](#health-checks-in-the-clouds).
   Take a host name that no listener for your clusters covers, or one of them could claim it.

Let nobody else write in that namespace.
Who can write there can sign in to the clouds as any of your clusters.

Uninstalling the chart, changing `discovery.namespace`, or an upgrade with new values that leave out `discovery.url` deletes that namespace.
Your route goes with it, and pods lose their roles in the clouds.

## For each cluster

1. Set this, best when you create the cluster:

    ```yaml
    spec:
      serviceAccount:
        discovery: Public
    ```

    On a running cluster it replaces the API server's pods twice.

2. Wait until `status.serviceAccount.issuers` lists `https://oidc.example.com/<UID of the ControlPlane>` first.
   On a running cluster wait until the old issuer has a `stoppedSigningTime`, too: until then it may still sign.
3. Register that issuer:

    | | What to register | What to run in the cluster |
    |---|---|---|
    | AWS | an IAM OIDC provider | [amazon-eks-pod-identity-webhook](https://github.com/aws/amazon-eks-pod-identity-webhook) |
    | Azure | a federated credential | [azure-workload-identity](https://azure.github.io/azure-workload-identity/) |
    | Google Cloud | a workload identity pool provider | nothing |
    | Vault | a JWT auth method with this `oidc_discovery_url` | nothing |

4. Restart the pods that need the identity.

To check, open `<issuer>/.well-known/openid-configuration`.

## Keep in mind

- Give each cloud a token with an audience of its own.
  Never accept `https://kubernetes.default.svc.cluster.local`: every pod has a token for that.
- An issuer that a cluster used before stays valid for at least a year.
  Remove a registration once `status.serviceAccount.issuers` no longer lists it, or when you delete the cluster.
- A cluster that [replaces another](replace.md) has a new UID, and so a new issuer to register.
- AWS allows 100 OIDC providers in an account until you ask for more.
- Do not add a cloud's audience to the flag `api-audiences`: every pod's token would be good for that cloud.
- Without an issuer of its own, all clusters have the same issuer, so nobody outside can tell their tokens apart.

If the issuer does not come, the message of `APIServerReady` says why, although the condition is true.

## If you serve the documents yourself

Set `serviceAccount.issuer` to their URL, and leave `discovery` out.
Your documents need the public keys that the cluster gives here:

```sh
kubectl --kubeconfig prod-eu.kubeconfig get --raw /openid/v1/jwks
```

Let caches keep the documents for an hour at most, in all: the time of a CDN and the `max-age` of a client add up.
Lodia gives a new key that long to reach everybody before it signs.

[A rotation of the ServiceAccount key](rotate-serviceaccount-key.md) changes them, and the message of its object says when:

1. While it is `Preparing`, add the new key at once: the message names its id, and when it begins to sign, about an hour later.
   The command above shows it within some minutes.
2. Once it is `Completed`, take the old one out.

With `gracePeriodSeconds: 0` the new key signs at once, and its tokens are refused outside until you have added it.

## Health checks in the clouds

On GKE, in the namespace `lodia-discovery`:

```yaml
apiVersion: cloud.google.com/v1
kind: BackendConfig
metadata:
  name: lodia-discovery
  namespace: lodia-discovery
spec:
  healthCheck: {type: HTTP, port: 8081, requestPath: /readyz}
```

and in the chart's values:

```yaml
discovery:
  service:
    annotations:
      cloud.google.com/backend-config: '{"default": "lodia-discovery"}'
      cloud.google.com/neg: '{"ingress": true}'
```

On AWS, annotate the Ingress of an Application Load Balancer:

```yaml
alb.ingress.kubernetes.io/target-type: ip
alb.ingress.kubernetes.io/healthcheck-port: '8081'
alb.ingress.kubernetes.io/healthcheck-path: /readyz
```

and set `elbv2.k8s.aws/pod-readiness-gate-inject: enabled` in `discovery.namespaceLabels`.
