# vast-admin-mcp Helm chart

Deploys the VAST Admin MCP server on Kubernetes. The server answers MCP over streamable HTTP and talks to one or more VAST clusters (VMS) on behalf of its callers.

The chart gives you:

- `config.json` generated from values. Secrets are referenced, never written into the ConfigMap.
- Bearer-token auth by default, with a token generated on first install and kept across upgrades.
- Per-user VAST credentials (`auth_method: per_request`) for deployments behind an identity-aware gateway.
- A non-root pod with a read-only root filesystem, using the published image as-is.
- Optional Ingress, Gateway API `HTTPRoute`, NetworkPolicy, HTTPS inside the pod, and list/view template overrides.
- A `helm test` hook that checks `/health`.

- [Prerequisites](#prerequisites)
- [Quick start](#quick-start)
- [Cluster credentials](#cluster-credentials)
- [Per-user credentials behind a gateway](#per-user-credentials-behind-a-gateway)
- [Client authentication](#client-authentication)
- [Read-only and read-write mode](#read-only-and-read-write-mode)
- [Exposing the server](#exposing-the-server)
- [TLS](#tls)
- [Graphs](#graphs)
- [Template overrides](#template-overrides)
- [Network policy](#network-policy)
- [Connecting MCP clients](#connecting-mcp-clients)
- [Upgrade and uninstall](#upgrade-and-uninstall)
- [Using your own image](#using-your-own-image)
- [Values reference](#values-reference)
- [Troubleshooting](#troubleshooting)

## Prerequisites

- Kubernetes 1.25 or later and Helm 3.8 or later.
- Network access from the cluster's pods to each VMS address on HTTPS (443).
- Access to the image `docker.io/vastdataorg/vast-admin-mcp`, or a mirror of it (see [Using your own image](#using-your-own-image)).
- For external access: an Ingress controller or a Gateway API implementation.

## Quick start

This installs the server with one VAST cluster and a stored service-account password.

1. Create the namespace and a Secret for the VMS password. Every key in the Secret becomes an environment variable, so use a valid variable name:

   ```bash
   kubectl create namespace vast-admin-mcp
   kubectl -n vast-admin-mcp create secret generic vast-admin-mcp-credentials \
     --from-literal=VMS1_PASSWORD='<password>'
   ```

2. Write `my-values.yaml`:

   ```yaml
   clusters:
     - cluster: vms1.example.com        # VMS address
       cluster_name: cluster1
       username: mcp-reader
       password: env:VMS1_PASSWORD      # read from the Secret above
       tenant: default
       user_type: SUPER_ADMIN

   credentials:
     existingSecret: vast-admin-mcp-credentials
   ```

3. Install from a checkout of this repository:

   ```bash
   helm install vast-admin-mcp deploy/helm/vast-admin-mcp \
     -n vast-admin-mcp -f my-values.yaml --wait
   ```

4. Check it, and read the generated client token:

   ```bash
   helm test vast-admin-mcp -n vast-admin-mcp

   kubectl -n vast-admin-mcp port-forward svc/vast-admin-mcp 8000:8000 &
   curl http://127.0.0.1:8000/health
   # {"status":"healthy","service":"vast-admin-mcp","mode":"readonly","transport":"http"}

   kubectl -n vast-admin-mcp get secret vast-admin-mcp-auth \
     -o jsonpath='{.data.token}' | base64 -d
   ```

The MCP endpoint is `http://vast-admin-mcp.vast-admin-mcp.svc:8000/mcp/` inside the cluster. Clients send `Authorization: Bearer <token>`.

> Resource names follow the usual Helm pattern `<release>-vast-admin-mcp`. When the release name already contains `vast-admin-mcp` (as above), the release name is used alone.

## Cluster credentials

`clusters` is copied into `config.json` as-is, so any key the server supports can be set (`cluster`, `cluster_name`, `username`, `password`, `api_token`, `tenant`, `user_type`, `auth_method`, ...). See the project README for the full cluster format. Each secret value takes one of these forms:

| Form | Where the value comes from | What else you need |
|---|---|---|
| `env:VAR` | An environment variable in the pod | A Secret whose key is `VAR`, given as `credentials.existingSecret`, or listed in `credentials.values` |
| `k8s:<namespace>/<secret>/<key>` | Read from the Kubernetes API at call time | `rbac.secretReader.enabled: true` and the Secret's name in `rbac.secretReader.secretNames` |

**`env:` with your own Secret (recommended).** Create the Secret yourself (with `kubectl`, External Secrets, Sealed Secrets, ...) and set `credentials.existingSecret`. Every key is loaded with `envFrom`.

**`env:` with a chart-made Secret.** Handy for tests. The value ends up in your Helm values and release history:

```yaml
credentials:
  values:
    VMS1_PASSWORD: "<password>"
```

**`k8s:` references.** The chart creates a Role that can `get` only the Secrets you list, and turns on the service account token:

```yaml
clusters:
  - cluster: vms1.example.com
    cluster_name: cluster1
    username: mcp-reader
    password: k8s:vast-admin-mcp/vast-admin-mcp-secrets/vms1-password
    tenant: default
    user_type: SUPER_ADMIN
rbac:
  secretReader:
    enabled: true
    secretNames: [vast-admin-mcp-secrets]
```

Other top-level `config.json` keys go in `extraConfig`, for example `extraConfig: {capacity_unit_base: 1024}`.

## Per-user credentials behind a gateway

When the server runs behind a gateway that signs its users in (for example a portal using the same directory as the VAST clusters), a cluster can use each caller's own VMS session instead of stored credentials. VAST then applies that user's roles and records their name in its audit log.

```yaml
clusters:
  - cluster: vms1.example.com
    cluster_name: cluster1
    auth_method: per_request          # no username, password or token stored
    user_type: SUPER_ADMIN
    tenant: ""

# Links a gateway may put in X-VAST-Sign-In-URL (empty = any https host)
signInUrlHosts: [portal.example.com]

networkPolicy:
  enabled: true
  from:
    - namespaceSelector: {matchLabels: {kubernetes.io/metadata.name: my-gateway}}
      podSelector: {matchLabels: {app: my-gateway}}
```

The gateway sends `X-VAST-Bearer: cluster1=<VMS access token>` on every MCP request. A call without a token for a `per_request` cluster fails with a clear error; the server never falls back to other credentials. The header format and behaviour are described in [docs/per-request-auth.md](../../../docs/per-request-auth.md).

Only the gateway should reach the server in this mode. Use a NetworkPolicy, and either keep bearer auth on (the gateway sends the token) or set `auth.type: none` when the policy alone limits access.

## Client authentication

`auth.type` decides how MCP clients authenticate to the server itself. This is separate from how the server authenticates to VAST.

| `auth.type` | Behaviour |
|---|---|
| `bearer` (default) | Clients send `Authorization: Bearer <token>`. The chart sets the token in `VAST_ADMIN_MCP_AUTH_TOKEN`. |
| `oauth` | The contents of `auth.oauth` go into `config.json` `http_server.auth`. |
| `none` | No client auth. Use it only when a gateway or NetworkPolicy restricts access. |

The bearer token comes from the first of these that is set:

1. `auth.bearer.existingSecret` (key `auth.bearer.existingSecretKey`, default `token`). This is the recommended way.
2. `auth.bearer.token`, stored by the chart in `<fullname>-auth`.
3. A generated `vamt_...` token in `<fullname>-auth`. Upgrades reuse it, and it survives `helm uninstall` (`helm.sh/resource-policy: keep`).

To rotate a generated token, delete the Secret and upgrade:

```bash
kubectl -n vast-admin-mcp delete secret vast-admin-mcp-auth
helm upgrade vast-admin-mcp deploy/helm/vast-admin-mcp -n vast-admin-mcp -f my-values.yaml
```

The Deployment does not restart when only the Secret changes, so restart it after a rotation: `kubectl -n vast-admin-mcp rollout restart deploy/vast-admin-mcp`.

For OAuth, keep the client secret out of values with an `env:` or `k8s:` reference. The available keys are listed in the project README.

```yaml
auth:
  type: oauth
  oauth:
    provider: oidc
    oidc_issuer: https://idp.example.com/realms/main
    client_id: vast-admin-mcp
    client_secret: env:OAUTH_CLIENT_SECRET
    base_url: https://mcp.example.com
credentials:
  existingSecret: vast-admin-mcp-credentials   # holds OAUTH_CLIENT_SECRET
```

## Read-only and read-write mode

By default (`readWrite: false`) only list and query tools are registered. With `readWrite: true` the server also registers the create and delete tools: views, tenants, VIP pools, users, groups, S3 keys, snapshots, quotas and so on. Every write tool supports `dry_run`.

What a write may change is still limited by the VAST role of the user doing the call: the stored user, or the caller in per-user mode. Give stored users the narrowest role that covers what agents should do.

## Exposing the server

Use one of these:

- **Inside the cluster only** (default): `ClusterIP` Service on port 8000.
- **NodePort:** `service.type: NodePort` with `service.nodePort: 30800`.
- **Ingress:**

  ```yaml
  ingress:
    enabled: true
    className: nginx
    annotations:
      # long tool calls and streamed answers
      nginx.ingress.kubernetes.io/proxy-read-timeout: "600"
      nginx.ingress.kubernetes.io/proxy-send-timeout: "600"
      nginx.ingress.kubernetes.io/proxy-buffering: "off"
    hosts:
      - host: mcp.example.com
        paths: [{path: /, pathType: Prefix}]
    tls:
      - secretName: mcp-example-com-tls
        hosts: [mcp.example.com]
  ```

- **Gateway API:**

  ```yaml
  httpRoute:
    enabled: true
    parentRefs:
      - name: my-gateway
        namespace: gateway-system
        sectionName: https
    hostnames: [mcp.example.com]
    timeouts: {request: 600s}
  ```

Some tool calls (multi-cluster lists, dataflow, performance graphs) take minutes, so raise the proxy timeouts above their defaults. Answers are streamed, so turn off response buffering where the proxy has it.

Keep `replicaCount: 1`. MCP sessions live in the pod's memory, so a second replica only works with session affinity on the `mcp-session-id` header.

## TLS

TLS usually ends at the Ingress or Gateway, and the pod serves plain HTTP. To serve HTTPS from the pod as well, create a `kubernetes.io/tls` Secret and enable it:

```bash
kubectl -n vast-admin-mcp create secret tls vast-admin-mcp-tls --cert=tls.crt --key=tls.key
```

```yaml
tls:
  enabled: true
  secretName: vast-admin-mcp-tls
```

The probes and `helm test` then use HTTPS. Tell your proxy that the backend is HTTPS, for example `nginx.ingress.kubernetes.io/backend-protocol: HTTPS` or a `BackendTLSPolicy`.

## Graphs

Performance tools render PNG graphs and return a link to `/graphs/<file>.png` on the server.

- `graphs.publicBaseUrl` sets the base of those links, for example `https://mcp.example.com`. Without it, links use the pod's own address, which clients outside the cluster cannot reach.
- With bearer auth on, fetching a graph needs the token too. Set `graphs.disableAuth: true` to serve graph files without it. File names from `per_request` clusters are unguessable.

## Template overrides

List tools are driven by a YAML template inside the image. You can supply your own changes without rebuilding:

```yaml
templates:
  listModifications: |
    # same format as ~/.vast-admin-mcp/mcp_list_template_modifications.yaml
    ...
  viewTemplates: |
    { "...": "same format as view_templates.json" }
```

Both are mounted from the ConfigMap and passed with `VAST_ADMIN_MCP_TEMPLATE_MODIFICATIONS_FILE` and `VAST_ADMIN_MCP_VIEW_TEMPLATE_FILE`. See `TEMPLATE_STRUCTURE.md` in the project root for the format.

## Network policy

`networkPolicy.enabled: true` admits traffic on the server port only from the peers in `networkPolicy.from`. Include your Ingress controller or Gateway pods, and any in-cluster callers:

```yaml
networkPolicy:
  enabled: true
  from:
    - namespaceSelector: {matchLabels: {kubernetes.io/metadata.name: ingress-nginx}}
    - podSelector: {matchLabels: {app: my-agent}}
```

Kubelet probes come from the node. Most CNIs always allow them; if yours doesn't, add the node CIDR as an `ipBlock`. Leave `from` empty only if you want to block all traffic.

## Connecting MCP clients

Any MCP client that speaks streamable HTTP can connect. Use the endpoint URL with the trailing slash, `/mcp/`.

Claude Code:

```bash
claude mcp add --transport http vast-admin https://mcp.example.com/mcp/ \
  --header "Authorization: Bearer $VAST_ADMIN_MCP_TOKEN"
```

Generic JSON configuration (Cursor, VS Code and others):

```json
{
  "mcpServers": {
    "vast-admin": {
      "url": "https://mcp.example.com/mcp/",
      "headers": {"Authorization": "Bearer <token>"}
    }
  }
}
```

## Upgrade and uninstall

```bash
# new chart or values
helm upgrade vast-admin-mcp deploy/helm/vast-admin-mcp -n vast-admin-mcp -f my-values.yaml --wait

# a specific server version
helm upgrade vast-admin-mcp deploy/helm/vast-admin-mcp -n vast-admin-mcp -f my-values.yaml \
  --set image.tag=0.3.0 --wait

helm uninstall vast-admin-mcp -n vast-admin-mcp
```

A change to the generated config restarts the pod (`checksum/config` annotation). `helm uninstall` keeps the generated token Secret, `<fullname>-auth`. Delete it, or the namespace, to remove it.

## Using your own image

The chart works with the published image and with images built from this repository's `Dockerfile`:

```bash
make build-docker      # builds the wheel into dist/, then the image
```

```yaml
image:
  repository: registry.example.com/vast-admin-mcp
  tag: "0.3.0"
imagePullSecrets: [{name: my-registry-secret}]
```

The image's default user is root. The chart runs it as uid 1000 anyway, with `HOME=/var/lib/vast-admin-mcp` on an `emptyDir` so the server can keep its config copy, logs and graphs there. Any image that has `sh` and the `vast-admin-mcp` command on `PATH` works.

## Values reference

| Key | Default | Description |
|---|---|---|
| `image.repository` | `docker.io/vastdataorg/vast-admin-mcp` | Image |
| `image.tag` | `""` (appVersion) | Image tag |
| `image.pullPolicy` | `IfNotPresent` | |
| `imagePullSecrets` | `[]` | |
| `readWrite` | `false` | Register create/delete tools |
| `debug` | `false` | Debug logging |
| `port` | `8000` | Container port |
| `path` | `/mcp/` | MCP endpoint path (health is `/health`) |
| `clusters` | one example cluster | `config.json` clusters, copied as-is; at least one is required |
| `extraConfig` | `{}` | Extra top-level `config.json` keys |
| `credentials.existingSecret` | `""` | Secret loaded as env vars (for `env:` references) |
| `credentials.values` | `{}` | Or: key/values for a chart-made Secret |
| `rbac.secretReader.enabled` | `false` | Allow `k8s:` references |
| `rbac.secretReader.secretNames` | `[]` | Secrets the pod may read |
| `auth.type` | `bearer` | `bearer`, `oauth` or `none` |
| `auth.bearer.existingSecret` | `""` | Secret with the client token |
| `auth.bearer.existingSecretKey` | `token` | Key in that Secret |
| `auth.bearer.token` | `""` | Token in values (else generated) |
| `auth.oauth` | `{}` | `http_server.auth` for OAuth |
| `signInUrlHosts` | `[]` | Allowed `X-VAST-Sign-In-URL` hosts |
| `graphs.publicBaseUrl` | `""` | Base URL of graph links |
| `graphs.disableAuth` | `false` | Serve graphs without the bearer token |
| `templates.listModifications` | `""` | List template modifications (YAML) |
| `templates.viewTemplates` | `""` | View templates (JSON) |
| `tls.enabled` | `false` | HTTPS in the pod |
| `tls.secretName` | `""` | TLS Secret |
| `extraEnv` / `extraEnvFrom` | `[]` | Extra environment (proxies and similar) |
| `extraVolumes` / `extraVolumeMounts` | `[]` | Extra volumes, e.g. a CA bundle |
| `replicaCount` | `1` | Keep 1 (in-memory MCP sessions) |
| `podAnnotations` / `podLabels` | `{}` | |
| `podSecurityContext` | non-root 1000, `RuntimeDefault` | |
| `securityContext` | read-only root FS, no privilege escalation, drop ALL | |
| `resources` | requests 100m / 256Mi, limit 1Gi | |
| `probes.readiness` / `probes.liveness` | see `values.yaml` | Generous timeouts; `/health` shares the event loop with tool calls |
| `homeSizeLimit` | `512Mi` | `emptyDir` size for `$HOME` |
| `nodeSelector` / `tolerations` / `affinity` | empty | |
| `serviceAccount.create` / `.name` / `.annotations` | `true` / `""` / `{}` | |
| `service.type` / `.port` / `.nodePort` / `.annotations` | `ClusterIP` / `8000` / `null` / `{}` | |
| `ingress.*` | disabled | `className`, `annotations`, `hosts`, `tls` |
| `httpRoute.*` | disabled | `parentRefs`, `hostnames`, `timeouts`, `annotations` |
| `networkPolicy.enabled` / `.from` | `false` / `[]` | |

## Troubleshooting

| Symptom | Likely cause |
|---|---|
| `401 Unauthorized` from `/mcp/` | Missing or wrong `Authorization: Bearer` token. Read it from the auth Secret (see [Quick start](#quick-start)). |
| `Environment variable 'X' not set` in a tool answer | The `env:X` reference has no matching key in `credentials.existingSecret` / `credentials.values`. |
| `Forbidden` reading a `k8s:` secret | Enable `rbac.secretReader` and list the Secret in `secretNames`. The reference's namespace must be the release namespace. |
| Tool answer says a VAST token is missing | The cluster is `per_request` and the caller sent no `X-VAST-Bearer` for it. |
| Pod restarts during long calls | Raise `probes.liveness.timeoutSeconds` / `failureThreshold`. |
| Client times out on large lists | Raise the Ingress/Gateway timeouts (see [Exposing the server](#exposing-the-server)). |
| Graph links do not open | Set `graphs.publicBaseUrl`; with bearer auth, either send the token or set `graphs.disableAuth`. |
| `Session not found` after scaling up | Use one replica, or session affinity on `mcp-session-id`. |

Logs: `kubectl -n vast-admin-mcp logs deploy/vast-admin-mcp`. Set `debug: true` for more detail.
