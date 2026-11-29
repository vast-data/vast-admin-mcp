"""Checks applied to every write (POST, PUT, PATCH, DELETE) before it is sent.

Dry run: inside ``with dry_run():`` writes are recorded as ``{method, path, body}`` (secrets masked)
instead of being sent; GET lookups still run. Tools return ``dry_run_result(recorded)``.

Guard: a cluster's ``guarded_users`` config limits what those users (service accounts) may write::

    "guarded_users": {
      "svc-de-agent": {
        "allowed_endpoints": ["tenants", "vippools", "views", "topics", "dataengine"],
        "name_prefix_header": "X-Run-Prefix",
        "name_prefix_pattern": "^de-[a-z0-9-]+$"
      }
    }

A guarded user's write must target an allowed endpoint, carry the prefix header (matching the
pattern), and name an object that starts with that prefix. Some endpoints, tenant deletes and
objects named like the guarded user are refused whatever the config. Dry runs are checked too.
"""

import re
from contextlib import contextmanager
from contextvars import ContextVar
from typing import Any, Dict, Iterator, List, Optional

from .config import load_config
from .request_auth import _request_headers

MASK = '***'
SECRET_KEYS = frozenset({
    'password', 'secret_key', 'token', 'client_key_b64', 'client_certificate_b64',
    'certificate_authority_b64', 'kafka_ca_certificate',
})
ALWAYS_REFUSED_ENDPOINTS = frozenset({
    'managers', 'roles', 'realms', 'apitokens', 'activedirectory', 'ldaps', 'localproviders',
})
DEFAULT_PREFIX_HEADER = 'X-Run-Prefix'

_recorded: ContextVar[Optional[List[Dict[str, Any]]]] = ContextVar('vast_admin_mcp_dry_run', default=None)


class WriteRefused(ValueError):
    """The guard refused a write; nothing was sent."""


def _is_secret(key: str) -> bool:
    key = str(key).lower()
    return key in SECRET_KEYS or key.endswith('_password') or key.endswith('_secret')


def redact(value: Any) -> Any:
    """Copy of ``value`` with secret fields replaced by ``***``."""
    if isinstance(value, dict):
        return {
            k: (MASK if _is_secret(k) and v not in (None, '') else redact(v))
            for k, v in value.items()
        }
    if isinstance(value, list):
        return [redact(v) for v in value]
    return value


def api_path(endpoint: str) -> str:
    """'users.5.access_keys' -> '/api/latest/users/5/access_keys/'."""
    return '/api/latest/' + '/'.join(endpoint.split('.')) + '/'


def dry_run_active() -> bool:
    return _recorded.get() is not None


@contextmanager
def dry_run(enabled: bool = True) -> Iterator[Optional[List[Dict[str, Any]]]]:
    """Record writes instead of sending them; yields the list of recorded requests (None if disabled)."""
    if not enabled:
        yield None
        return
    token = _recorded.set([])
    try:
        yield _recorded.get()
    finally:
        _recorded.reset(token)


def dry_run_result(requests: List[Dict[str, Any]]) -> Dict[str, Any]:
    return {'dry_run': True, 'requests': requests}


def before_write(client, endpoint: str, method: str, body: Dict[str, Any],
                 target: Optional[Dict[str, Any]] = None) -> bool:
    """Guard check, then record the write in a dry run. Returns True when the caller should send it."""
    check_guard(client, endpoint, method.lower(), body, target)
    recorded = _recorded.get()
    if recorded is None:
        return True
    recorded.append({'method': method.upper(), 'path': api_path(endpoint), 'body': redact(body)})
    return False


def _cluster_info_for(address: Any) -> Optional[Dict[str, Any]]:
    if not isinstance(address, str) or not address:
        return None
    for entry in load_config().get('clusters', []):
        if entry.get('cluster') == address:
            return entry
    return None


def _object_name(body: Dict[str, Any], target: Optional[Dict[str, Any]]) -> Optional[str]:
    """The written object's name: the existing/parent object's, else the body's (a path's last segment)."""
    for source in (target, body):
        if not isinstance(source, dict):
            continue
        name = source.get('name') or source.get('username')
        if name:
            return str(name)
        path = source.get('path')
        if path:
            return str(path).rstrip('/').rsplit('/', 1)[-1]
    return None


def _rules_for(guarded: Dict[str, Any], username: Optional[str]) -> Optional[Dict[str, Any]]:
    if not username:
        return None
    for name, rules in guarded.items():
        if str(name).lower() == username.lower():
            return rules or {}
    return None


def check_guard(client, endpoint: str, method: str, body: Dict[str, Any],
                target: Optional[Dict[str, Any]] = None) -> None:
    """Raise WriteRefused when a guarded user may not send this write. No-op without guarded_users."""
    address = client.__dict__.get('_address') if hasattr(client, '__dict__') else None
    cluster_info = _cluster_info_for(address)
    guarded = (cluster_info or {}).get('guarded_users')
    if not guarded:
        return

    from .identity import identify
    try:
        username = identify(client, address, cluster_info).get('username')
    except Exception as e:
        raise WriteRefused(f"Write refused: guarded_users is configured but the caller can't be identified ({e})")
    rules = _rules_for(guarded, username)
    if rules is None:
        return

    def refuse(reason: str) -> None:
        raise WriteRefused(f"Write refused for guarded user '{username}': {reason}. Nothing was sent.")

    top = endpoint.split('.')[0]
    if top in ALWAYS_REFUSED_ENDPOINTS:
        refuse(f"'{top}' can never be changed by a guarded user")
    if top == 'tenants' and method == 'delete':
        refuse("tenants can never be deleted by a guarded user")
    if top not in (rules.get('allowed_endpoints') or []):
        refuse(f"endpoint '{top}' is not in allowed_endpoints")

    header = rules.get('name_prefix_header') or DEFAULT_PREFIX_HEADER
    prefix = (_request_headers().get(header.lower()) or '').strip()
    if not prefix:
        refuse(f"the request has no {header} header")
    pattern = rules.get('name_prefix_pattern')
    if pattern and not re.fullmatch(pattern, prefix):
        refuse(f"{header} '{prefix}' does not match {pattern}")

    name = _object_name(body, target)
    if not name:
        refuse("the object's name can't be determined")
    if username.lower() in name.lower():
        refuse(f"'{name}' is named like the guarded user")
    if not name.startswith(prefix):
        refuse(f"'{name}' does not start with the run prefix '{prefix}'")
