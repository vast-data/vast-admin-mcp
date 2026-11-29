"""Per-request VAST credentials for HTTP deployments behind a gateway.

Opt-in per cluster: a cluster whose config entry has ``"auth_method": "per_request"`` stores no
credentials. Each MCP request must carry the caller's own VMS session (Bearer) token for it in the
``X-VAST-Bearer`` header, so VAST applies that user's own roles and records their name::

    X-VAST-Bearer: cluster1=<access token>, cluster2=<access token>

Keys match a cluster's ``cluster`` address or ``cluster_name`` (case-insensitive). The header is only
honoured for clusters configured as ``per_request``: the address always comes from config.json, so a
caller can't point the server at another host, and clusters with stored credentials behave exactly
as before. A per_request cluster without a token for it raises PerRequestAuthRequired; there is never
a fallback to other credentials.

The token is usually a VMS access token from ``POST /api/token/`` (username/password, AD users too),
obtained by the gateway in front of this server; the gateway refreshes it with ``/api/token/refresh/``.
"""

import hashlib
import logging
import os
from typing import Any, Dict, Iterable, Optional
from urllib.parse import urlsplit

PER_REQUEST_AUTH_METHOD = "per_request"
BEARER_HEADER = "x-vast-bearer"
SIGN_IN_URL_HEADER = "x-vast-sign-in-url"
SIGN_IN_URL_HOSTS_ENV = "VAST_ADMIN_MCP_SIGN_IN_URL_HOSTS"
MAX_SIGN_IN_URL_LENGTH = 512


class PerRequestAuthRequired(ValueError):
    """A per_request cluster was called without the caller's VAST token for it."""


class PerRequestTokenRejected(PerRequestAuthRequired):
    """VMS refused the caller's token (expired, revoked or not a token): not a permission answer."""


def is_token_rejection(status: int, body: bytes) -> bool:
    """VMS answers a bad session token with 401, or 403 "Given token not valid ..." (code token_not_valid)."""
    if status == 401:
        return True
    return status == 403 and (b"token_not_valid" in (body or b"") or b"Given token not valid" in (body or b""))


def uses_per_request_auth(cluster_info: Dict[str, Any]) -> bool:
    return str(cluster_info.get("auth_method", "")).strip().lower() == PER_REQUEST_AUTH_METHOD


def _request_headers() -> Dict[str, str]:
    """Headers of the current MCP HTTP request; empty outside one (stdio, CLI, tests)."""
    try:
        from fastmcp.server.dependencies import get_http_headers
    except Exception:  # fastmcp without the helper: no per-request credentials
        return {}
    try:
        return {k.lower(): v for k, v in (get_http_headers() or {}).items()}
    except Exception:
        return {}


def _strip_bearer(value: str) -> str:
    value = value.strip()
    return value[7:].strip() if value[:7].lower() == "bearer " else value


def parse_bearer_header(value: Optional[str]) -> Dict[str, str]:
    """``a=tok1, b=tok2`` -> {"a": "tok1", "b": "tok2"} (keys lower-cased; malformed parts ignored).

    A leading ``Bearer `` on the value or on one token is ignored: gateways such as LiteLLM (on-behalf-of,
    ``upstream_token_header``) always add it."""
    tokens: Dict[str, str] = {}
    if not value:
        return tokens
    for part in _strip_bearer(value).split(","):
        key, sep, token = part.strip().partition("=")
        key, token = key.strip().lower(), _strip_bearer(token)
        if sep and key and token:
            tokens[key] = token
    return tokens


def bearer_token_for(cluster_address: str, cluster_info: Dict[str, Any]) -> Optional[str]:
    """The caller's token for this cluster from the current request, or None."""
    tokens = parse_bearer_header(_request_headers().get(BEARER_HEADER))
    if not tokens:
        return None
    for key in (cluster_address, cluster_info.get("cluster"), cluster_info.get("cluster_name")):
        if key and str(key).lower() in tokens:
            return tokens[str(key).lower()]
    return None


def _allowed_sign_in_hosts(allowed_hosts: Optional[Iterable[str]] = None) -> set[str]:
    if allowed_hosts is None:
        raw = os.environ.get(SIGN_IN_URL_HOSTS_ENV, "")
        allowed_hosts = raw.split(",")
    return {h.strip().lower() for h in allowed_hosts if h and h.strip()}


def parse_sign_in_url(
    value: Optional[str],
    allowed_hosts: Optional[Iterable[str]] = None,
) -> Optional[str]:
    """Validate a gateway-supplied sign-in URL (https only, no credentials/control chars, optional host allow-list)."""
    if not value:
        return None
    url = value.strip()
    if not url or len(url) > MAX_SIGN_IN_URL_LENGTH:
        return None
    if any(ord(ch) < 32 or ord(ch) == 127 or ch.isspace() for ch in url):
        return None
    try:
        parsed = urlsplit(url)
        _ = parsed.port  # raises ValueError on invalid port
    except ValueError:
        return None
    if parsed.scheme.lower() != "https" or not parsed.hostname:
        return None
    if parsed.username is not None or parsed.password is not None:
        return None
    hosts = _allowed_sign_in_hosts(allowed_hosts)
    if hosts and parsed.hostname.lower() not in hosts:
        return None
    return url


def sign_in_url_from_request() -> Optional[str]:
    """Return the validated sign-in URL from the current MCP HTTP request, or None."""
    return parse_sign_in_url(_request_headers().get(SIGN_IN_URL_HEADER))


def require_bearer_token(cluster_address: str, cluster_info: Dict[str, Any]) -> str:
    token = bearer_token_for(cluster_address, cluster_info)
    if not token:
        name = cluster_info.get("cluster_name") or cluster_address
        sign_in_url = sign_in_url_from_request()
        if sign_in_url:
            raise PerRequestAuthRequired(
                f"Cluster {name} uses per-user VAST credentials: this request has no VAST token for it. "
                f"Sign in to VAST at {sign_in_url} and retry."
            )
        raise PerRequestAuthRequired(
            f"Cluster {name} uses per-user VAST credentials: this request has no VAST token for it "
            f"(header X-VAST-Bearer: {name}=<VMS access token>)"
        )
    return token


def token_fingerprint(token: str) -> str:
    """Short, non-reversible id for cache keys and logs (never log the token itself)."""
    return hashlib.sha256(token.encode("utf-8")).hexdigest()[:16]


def log_per_request_client(cluster_address: str, token: str) -> None:
    logging.debug("Using per-request VAST token %s for %s", token_fingerprint(token), cluster_address)
