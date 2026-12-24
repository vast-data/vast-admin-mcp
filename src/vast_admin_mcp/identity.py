"""Who the calling VAST credentials belong to (``whoami_vast`` and the write guard).

For ``per_request`` clusters the token's claims are only used to find the user id: the identity is
what VMS returns for ``GET managers/{user_id}/`` made with that same token, so a tampered token gets
``token_not_valid`` (PerRequestTokenRejected) and another user's id gets 404. Clusters with stored
username/password look the configured user up with ``managers/?username=``.
"""

import base64
import json
import logging
import time
from typing import Any, Dict, List, Optional

from .request_auth import token_fingerprint, uses_per_request_auth

IDENTITY_TTL_SECONDS = 600

_identity_cache: Dict[str, tuple] = {}


def token_claims(token: str) -> Dict[str, Any]:
    """Unverified JWT claims (VMS checks the token itself on the managers call)."""
    try:
        payload = token.split('.')[1]
        payload += '=' * (-len(payload) % 4)
        claims = json.loads(base64.urlsafe_b64decode(payload))
        return claims if isinstance(claims, dict) else {}
    except Exception:
        return {}


def _summary(manager: Dict[str, Any], cluster_address: str, auth: str) -> Dict[str, Any]:
    tenant = manager.get('tenant') if isinstance(manager.get('tenant'), dict) else {}
    return {
        'cluster': cluster_address,
        'username': manager.get('username') or manager.get('name'),
        'user_type': manager.get('user_type'),
        'tenant_id': manager.get('tenant_id', tenant.get('id')),
        'tenant_name': tenant.get('name'),
        'roles': [r.get('name') for r in manager.get('roles') or [] if isinstance(r, dict)],
        'auth': auth,
    }


def _uses_api_token(cluster_info: Dict[str, Any]) -> bool:
    from .client import _uses_api_token as uses_api_token
    return uses_api_token(cluster_info)


def identify(
    client,
    cluster_address: str,
    cluster_info: Dict[str, Any],
    whitelist: Optional[Dict[str, List[str]]] = None,
) -> Dict[str, Any]:
    """Identity of the credentials ``client`` uses; cached per token (or per cluster) for 10 minutes."""
    from .client import call_vast_api

    per_request = uses_per_request_auth(cluster_info)
    if per_request:
        token = client._token
        cache_key = f"{cluster_address}#{token_fingerprint(token)}"
    elif _uses_api_token(cluster_info):
        raise ValueError(
            f"whoami is not available for cluster {cluster_address}: it uses an API token, "
            f"and VMS does not say which user owns it"
        )
    else:
        cache_key = f"{cluster_address}#stored"

    cached = _identity_cache.get(cache_key)
    if cached and cached[0] > time.time():
        return dict(cached[1])

    if per_request:
        claims = token_claims(token)
        user_id = claims.get('user_id')
        if user_id is None:
            raise ValueError("The VAST token has no user_id claim; cannot tell who it belongs to")
        rows = call_vast_api(client, f'managers.{int(user_id)}', 'get', whitelist=whitelist)
        if not rows:
            raise ValueError(f"VMS returned no manager for user id {user_id}")
        identity = _summary(rows[0], cluster_address, 'per_request')
        identity['tenant_guid'] = claims.get('tenant_guid')
    else:
        username = cluster_info.get('username')
        rows = call_vast_api(client, 'managers', 'get', params={'username': username}, whitelist=whitelist)
        matches = [r for r in rows if r.get('username') == username]
        if len(matches) != 1:
            raise ValueError(f"Expected one manager named '{username}' on {cluster_address}, found {len(matches)}")
        identity = _summary(matches[0], cluster_address, 'stored')

    _identity_cache[cache_key] = (time.time() + IDENTITY_TTL_SECONDS, identity)
    return dict(identity)


def whoami(cluster: str) -> Dict[str, Any]:
    """Identity of the credentials this request uses on ``cluster`` (name or address)."""
    from .client import create_vast_client, resolve_cluster_identifier
    from .config import load_config
    from .utils import get_api_whitelist

    if not cluster or not str(cluster).strip():
        raise ValueError("cluster is required")
    cluster_address, cluster_info, _ = resolve_cluster_identifier(str(cluster).strip(), load_config())
    client = create_vast_client(cluster_address)
    identity = identify(client, cluster_address, cluster_info, get_api_whitelist())
    identity.pop('tenant_guid', None)
    return identity


def resolve_own_tenant(
    client,
    cluster_address: str,
    cluster_info: Dict[str, Any],
    whitelist: Optional[Dict[str, List[str]]] = None,
) -> Optional[Dict[str, Any]]:
    """Caller's own tenant without listing ``/tenants`` (tenant admins get 403 there).

    Preference: ``login`` (password auth) → ``identify`` (per-request / managers) → config tenant.
    Returns ``{'id', 'name', 'guid'}`` with whatever fields are available.
    """
    from .client import _uses_api_token
    from .request_auth import uses_per_request_auth

    # Password auth: login works even when temporary-password / tenant-admin blocks /tenants.
    if not _uses_api_token(cluster_info) and not uses_per_request_auth(cluster_info):
        try:
            login = client.login.get()
            if isinstance(login, dict):
                tenant = login.get('tenant') if isinstance(login.get('tenant'), dict) else {}
                name = tenant.get('name') or cluster_info.get('tenant')
                tenant_id = login.get('tenant_id', tenant.get('id'))
                if name or tenant_id is not None:
                    return {'id': tenant_id, 'name': name, 'guid': None}
        except Exception as e:
            logging.debug(f"login unavailable for own-tenant on {cluster_address}: {e}")

    try:
        own = identify(client, cluster_address, cluster_info, whitelist)
        name = own.get('tenant_name') or cluster_info.get('tenant')
        if name or own.get('tenant_id') is not None:
            return {
                'id': own.get('tenant_id'),
                'name': name,
                'guid': own.get('tenant_guid'),
            }
    except Exception as e:
        logging.debug(f"identify unavailable for own-tenant on {cluster_address}: {e}")

    name = cluster_info.get('tenant')
    if name:
        return {'id': None, 'name': name, 'guid': None}
    return None


def clear_identity_cache() -> None:
    _identity_cache.clear()
