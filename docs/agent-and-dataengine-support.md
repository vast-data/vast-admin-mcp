# Spec: agent support and DataEngine setup tools

Status: draft for review (branch `feat/dataengine-agent-support`, based on 0.2.8 `0e0254d`)
Author: Mickey Shaul. Reviewer: Haim Marko.

## Why

vastde-agent (an assistant that guides SEs through deploying VAST DataEngine on the SE Lab) reaches
VAST only through this server, with each user's own VMS token (`per_request`). 0.2.8 covers the
basic objects (tenants, VIP pools, users, view policies, views, S3 keys). To walk the whole
DataEngine lab path, an MCP client still needs to:

1. know who the calling token belongs to (identity for a gateway or agent);
2. preview every write before sending it (show the user the exact request, export it as a script);
3. let a service account do privileged steps without being able to touch anything else;
4. create groups and prepare a tenant for DataEngine: provisioning, mTLS credentials, Kubernetes
   cluster and container registry registration (topics, functions, triggers and pipelines are in
   vastde-mcp).

The DataEngine calls follow the OCTO lab procedure "Enable Data Engine using vastpy-cli"
(Confluence 8135409810), which today needs `curl` for the `/api/latest/dataengine/` endpoints.

All of this is one merge request, grouped below. Nothing changes for existing users unless they
use the new tools or configure the guard.

## A. `whoami_vast`

| | |
|---|---|
| Tool | `whoami_vast(cluster)`, read-only, always registered |
| Returns | `{cluster, username, user_type, tenant_id, tenant_name, roles: [names], auth: "per_request" \| "stored"}` |
| VMS | `GET managers/{user_id}/` with the caller's token; `user_id` comes from the token's claims |

The token's claims are read without trusting them: the identity is whatever VMS returns for the
`managers/{user_id}/` call made with that same token. A tampered or expired token gets
`token_not_valid` from VMS (`PerRequestTokenRejected`), and another user's id is a 404 (verified on
var201, 2026-11-20). For clusters with stored credentials the configured user is looked up with
`managers/?username=`.

Whitelist: `managers` (GET only).

## B. `dry_run` on every write

Every `create_*_vast` and `delete_*_vast` tool, existing and new, gets `dry_run: bool = False`.

- With `dry_run=true`, argument checks and the lookups a tool needs (GETs: resolving names to ids)
  run as usual, but no POST, PATCH or DELETE is sent.
- The result is `{"dry_run": true, "requests": [{"method", "path", "body"}]}`, one entry per write
  the tool would send, in order (for example `create_s3_key_vast`: one POST to
  `users/{id}/access_keys/`).
- Secret fields are replaced with `"***"` in the returned body: `password`, `secret_key`, `token`,
  `client_key_b64`, `client_certificate_b64`, `certificate_authority_b64`, `kafka_ca_certificate`,
  and any key ending in `_password` or `_secret`.
- Implemented once, in `call_vast_api`: a context variable makes it record the write instead of
  sending it, so tools don't need their own dry-run code.

## C. Guard for service accounts

A service account (for vastde-agent: `svc-de-agent`) needs to create objects in tenants its users
can't, but must not be able to do anything else. Configured per cluster in `config.json`, off by
default:

```json
"guarded_users": {
  "svc-de-agent": {
    "allowed_endpoints": ["tenants", "vippools", "viewpolicies", "views", "users", "groups",
                          "dataengine"],
    "name_prefix_header": "X-Run-Prefix",
    "name_prefix_pattern": "^de-[a-z0-9-]+$"
  }
}
```

When `whoami` resolves the calling token to a guarded user, every non-GET call is checked in
`call_vast_api` before it is sent (and in dry runs too):

- the endpoint (or its parent, for `dataengine.*` and `users/{id}/access_keys`) must be in
  `allowed_endpoints`;
- the request must carry the prefix header, matching `name_prefix_pattern`;
- the object's `name` (or a view's `path` last segment) must start with that prefix; for deletes,
  the existing object's name is checked; for writes under another object (`users/{id}/access_keys`,
  DataEngine provisioning of a tenant), that object's name is checked;
- always refused, whatever the config: `managers`, `roles`, `realms`, `apitokens`,
  `activedirectory`, `ldaps`, `localproviders`, writes to any object named like the guarded user,
  and tenant deletes.

A refused call raises a clear error naming the rule; nothing is sent.

## D. Prepare a tenant for DataEngine

All take `cluster` and `tenant` (name); writes need `--read-write` and take `dry_run`.

| Tool | VMS call | Notes |
|---|---|---|
| `enable_dataengine_vast(tenant, broker_bucket, default_topic, dead_letter_topic, vip_pools?)` | `POST dataengine/setup-provisioning/` | asynchronous, returns the status object; `vip_pools` are names or ids |
| `dataengine_status_vast(tenant)` | `GET dataengine/setup-provisioning/?tenant_guid=` | read-only; `in_progress` / `completed` / error |
| `create_dataengine_mtls_vast(tenant, name, ca_b64, client_cert_b64, client_key_b64)` | `POST dataengine/mtls-authentication-credentials/` | the three values never appear in logs or results |
| `register_kubernetes_cluster_vast(tenant, name, kube_api_url, mtls_name, namespaces)` | `POST dataengine/kubernetes-clusters/` | adds `default` to `namespaces` (VMS requires it); URL must include the port; resolves the mTLS guid |
| `register_container_registry_vast(tenant, name, url, kubernetes_cluster, namespace="default")` | `POST dataengine/container-registries/` | resolves the cluster's VRN |
| `list_dataengine_kubernetes_clusters_vast`, `list_dataengine_container_registries_vast`, `list_dataengine_mtls_vast` | `GET dataengine/...?tenant_guid=` | read-only; the mTLS list shows names and ids only (VMS returns the key fields) |
| `delete_dataengine_kubernetes_clusters_vast`, `delete_dataengine_container_registries_vast`, `delete_dataengine_mtls_vast` (by name) | `DELETE dataengine/.../{guid}/` | ❓ path to confirm in the live test |

The tools take the tenant by name and resolve its `id` and `guid`. A tenant admin can't list
tenants (403): for them the caller's own tenant is used when the name matches (id from `whoami`,
guid from the token).

These are one-time steps that prepare a tenant, done right after creating it, its VIP pool and its
views, possibly by a service account under the guard (C). Day-to-day DataEngine work stays in
vastde-mcp (octo/vastde-mcp): topics, functions, triggers and pipelines; it already lists the
objects registered here. Not included: disabling DataEngine on a tenant (no documented endpoint).

`/api/latest/serverless/...` answers the same as `/dataengine/...` on 5.5 (checked on var201); the
tools use `dataengine/` as in the procedure.

## E. Groups

| Tool | VMS call |
|---|---|
| `list_groups_vast` (list command, `groups` in the template) | `GET groups/` |
| `create_group_vast(name, gid, local_provider?)` | `POST groups/` (`local_provider_id` defaults to the tenant's local provider, as `create_user_vast` does) |
| `delete_groups_vast(name)` (YAML `delete_cmds`) | `DELETE groups/{id}/` |

Identity policies are not part of the lab path today and are left out.

## F. Supporting changes

- `call_vast_api` accepts the DataEngine list shape `{"pagination": {"next_cursor"}, "data": [...]}`
  and follows its pages with `?cursor=` until an empty page (checked on var201).
- `list_tenants_vast` shows `guid` (DataEngine calls address tenants by guid).
- Whitelist additions: `managers` (GET), `groups: [post, delete]`, `dataengine: [post, delete]`.
- Writes that bypassed `call_vast_api` (clone, quota update, S3 key, YAML deletes) go through one
  helper, `send_write`, so dry run and the guard cover them too.

## Compatibility

- Read-only mode: only `whoami_vast`, the new list tools and `dataengine_status_vast` are added.
- `dry_run` defaults to `false`; existing calls behave exactly as in 0.2.8.
- The guard is inactive unless `guarded_users` is configured.

## Tests

Unit (no network, mocked client, like `tests/test_create_s3_key.py`):

- whoami: per_request token → `managers/{id}`; tampered token → `PerRequestTokenRejected`;
  stored credentials → `managers/?username=`.
- dry_run: each write tool returns its requests and sends nothing; secrets are masked; GET lookups
  still happen.
- guard: allowed write passes; wrong endpoint, missing or bad prefix header, name without prefix,
  always-refused endpoints, delete of an object without the prefix: refused before sending; dry
  runs are checked too; unguarded users are unaffected.
- DataEngine and groups: request paths and bodies, tenant guid resolution (including the tenant
  admin fallback), `default` namespace added, mTLS values masked, `{pagination, data}` paging.
- Read-only mode lists no new write tools.

Live, on var201 (`per_request`), run locally with a per-request token:

1. read-only as a tenant user: `whoami_vast`, list tools, `dataengine_status_vast`;
2. `dry_run=true` for every write tool: requests match the procedure;
3. full create, verify, delete of one set of objects named `de-agent-test-<n>-*`, with a role that
   allows it, including on failure; confirms the ❓ delete paths.

## Docs

README tool list, `docs/per-request-auth.md` (whoami, guard), CHANGELOG entry under the next
version.
