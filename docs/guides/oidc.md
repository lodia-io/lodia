---
description: "Sign in to a hosted Kubernetes cluster with an OIDC identity provider, set in its ControlPlane."
---

# Sign in with OIDC

People, and [components outside the management cluster](access.md#for-a-component), can sign in to a cluster with the tokens of your identity provider.
Name it in the `ControlPlane`:

```yaml
spec:
  apiServer:
    authentication:
      jwt:
      - issuer:
          url: https://login.example.com/realms/team-a
          audiences: [team-a-cluster]
        claimMappings:
          username: {claim: email, prefix: "oidc:"}
          groups: {claim: groups, prefix: "oidc:"}
```

Then give the groups their rights inside the cluster:

```sh
kubectl --kubeconfig prod-eu.kubeconfig create clusterrolebinding team-a-admins \
  --clusterrole=cluster-admin --group=oidc:admins
```

The fields are Kubernetes' own: its documentation covers [claims, rules and expressions](https://kubernetes.io/docs/reference/access-authn-authz/authentication/#using-authentication-configuration).
A token that maps to a name starting with `system:` or `lodia:` is refused, so use a prefix of your own.
On a cluster older than 1.37, use only what its own version supports: Lodia does not check that for you, and [its API server may not start again](#when-an-edit-does-not-take-effect).
On 1.38 Lodia still checks by 1.37's rules, so it refuses `isMask()`, which 1.38 adds.
[This example](../examples/README.md) maps claims with expressions, in which a list has to be written as `dyn(claims.roles)`.

An edit takes effect without a restart, within a few minutes.

## Where the API server looks for the provider

By default it goes through the cluster's own nodes.
So nobody can sign in this way before the first node has joined; a [`KubeconfigRequest`](access.md) works from the start.

With `issuer.egressSelectorType: controlplane` it goes from the management cluster instead.
A provider on a private address then needs a rule in [`network.apiServerEgress`](../operate/namespaces.md#what-the-pods-may-reach).

A provider that runs inside the cluster itself is reached by its Service name only with a node port or a load balancer whose IP address you named.
Otherwise use a name that the nodes can resolve.
The Service's IP address in `issuer.discoveryURL` is enough only if the provider's certificate holds it and its `jwks_uri` leads there, too.

## When an edit does not take effect

If the edit has an error, `APIServerReady` says `AuthenticationInvalid` and quotes it.
The API server goes on with what it had, or without any provider if that would no longer load either.

The API server loads a change only once every provider in the list answers.
Until then it goes on with what it had, and its log says `failed to update authentication config`.
Take the provider that is gone out of the list.

If its log says `failed to validate authentication config`, the list has something that the cluster's version does not support.
Take that out at once: the API server goes on with the old list, but does not start again with this one.

The metric `apiserver_authentication_config_controller_last_config_info` of the API server carries the SHA-256 of the file it uses.
That file is in the ConfigMap `<cluster>-authentication-config`.
