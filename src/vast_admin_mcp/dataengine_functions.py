"""Prepare a tenant for DataEngine: provisioning, mTLS credentials, Kubernetes cluster and
container registry registration.

Follows the OCTO lab procedure "Enable Data Engine using vastpy-cli". Topics, functions, triggers
and pipelines are day-to-day DataEngine work and live in vastde-mcp.
"""

import logging
from typing import Any, Dict, List, Optional
from urllib.parse import urlparse

from vastpy import RESTFailure

from .client import call_vast_api, create_vast_client, resolve_cluster_identifier, send_write
from .config import load_config
from .identity import identify
from .utils import get_api_whitelist
from .write_control import redact

DATAENGINE_KINDS = {
    'kubernetes_clusters': 'kubernetes-clusters',
    'container_registries': 'container-registries',
    'mtls': 'mtls-authentication-credentials',
}
MTLS_LIST_FIELDS = ('id', 'guid', 'vrn', 'name', 'description', 'tenant_guid', 'owner', 'created_at', 'updated_at')


def _connect(cluster: str):
    if not cluster or not str(cluster).strip():
        raise ValueError("cluster is required")
    cluster_address, cluster_info, _ = resolve_cluster_identifier(str(cluster).strip(), load_config())
    return cluster_address, cluster_info, create_vast_client(cluster_address), get_api_whitelist()


def resolve_tenant(client, cluster_address: str, cluster_info: Dict[str, Any], tenant: str,
                   whitelist) -> Dict[str, Any]:
    """{'id', 'name', 'guid'} of a tenant by name.

    Tenant admins can't list tenants (403): for them the caller's own tenant is used when its name
    matches (id from VMS, guid from the token)."""
    if not tenant or not str(tenant).strip():
        raise ValueError("tenant is required")
    name = str(tenant).strip()
    try:
        rows = call_vast_api(client, 'tenants', 'get', params={'name': name}, whitelist=whitelist)
    except RESTFailure as e:
        if e.status != 403:
            raise
        rows = None

    if rows is not None:
        matches = [t for t in rows if t.get('name') == name]
        if not matches:
            raise ValueError(f"Tenant '{name}' not found on cluster {cluster_address}")
        return {'id': matches[0].get('id'), 'name': name, 'guid': matches[0].get('guid')}

    own = identify(client, cluster_address, cluster_info, whitelist)
    if own.get('tenant_name') == name and own.get('tenant_guid'):
        return {'id': own.get('tenant_id'), 'name': name, 'guid': own['tenant_guid']}
    raise ValueError(
        f"You can't read tenant '{name}' on cluster {cluster_address} (your tenant is "
        f"'{own.get('tenant_name')}')"
    )


def _require_guid(tenant: Dict[str, Any]) -> str:
    if not tenant.get('guid'):
        raise ValueError(f"VMS returned no guid for tenant '{tenant['name']}'")
    return tenant['guid']


def _first(rows: Any) -> Dict[str, Any]:
    row = rows[0] if isinstance(rows, list) and rows else rows
    return redact(row) if isinstance(row, dict) else {}


def enable_dataengine(cluster: str, tenant: str, broker_bucket: str, default_topic: str,
                      dead_letter_topic: str, vip_pools: Optional[Any] = None) -> Dict[str, Any]:
    """Start DataEngine provisioning on a tenant (asynchronous: poll dataengine_status)."""
    for arg, value in (('broker_bucket', broker_bucket), ('default_topic', default_topic),
                       ('dead_letter_topic', dead_letter_topic)):
        if not value or not str(value).strip():
            raise ValueError(f"{arg} is required")
    cluster_address, cluster_info, client, whitelist = _connect(cluster)
    t = resolve_tenant(client, cluster_address, cluster_info, tenant, whitelist)
    payload: Dict[str, Any] = {
        'tenant_guid': _require_guid(t),
        'kafka_broker': {'type': 'Internal', 'name': str(broker_bucket).strip()},
        'default_topic_name': str(default_topic).strip(),
        'dead_letter_topic_name': str(dead_letter_topic).strip(),
    }
    if vip_pools:
        from .create_functions import _resolve_vippool_ids
        payload['vip_pools'] = _resolve_vippool_ids(client, vip_pools, whitelist)
    logging.info(f"Enabling DataEngine on tenant={t['name']} broker={payload['kafka_broker']['name']} on {cluster_address}")
    created = call_vast_api(client, 'dataengine.setup-provisioning', 'post', params=payload,
                            whitelist=whitelist, target=t)
    return {'Cluster': cluster_address, 'Tenant': t['name'], 'Status': _first(created)}


def dataengine_status(cluster: str, tenant: str) -> Dict[str, Any]:
    """Provisioning status of a tenant: in_progress, completed or an error, with its parameters."""
    cluster_address, cluster_info, client, whitelist = _connect(cluster)
    t = resolve_tenant(client, cluster_address, cluster_info, tenant, whitelist)
    rows = call_vast_api(client, 'dataengine.setup-provisioning', 'get',
                         params={'tenant_guid': _require_guid(t)}, whitelist=whitelist)
    return {'Cluster': cluster_address, 'Tenant': t['name'], 'Status': _first(rows)}


def _one_by_name(rows: List[Dict[str, Any]], name: str, what: str) -> Dict[str, Any]:
    matches = [r for r in rows if r.get('name') == name]
    if not matches:
        raise ValueError(f"{what} '{name}' not found")
    if len(matches) > 1:
        raise ValueError(f"Ambiguous {what} '{name}': {len(matches)} matches")
    return matches[0]


def _list_kind(client, kind: str, tenant_guid: str, whitelist) -> List[Dict[str, Any]]:
    rows = call_vast_api(client, f'dataengine.{DATAENGINE_KINDS[kind]}', 'get',
                         params={'tenant_guid': tenant_guid}, whitelist=whitelist)
    rows = [r for r in rows if r.get('tenant_guid') in (None, tenant_guid)]
    if kind == 'mtls':
        return [{k: r.get(k) for k in MTLS_LIST_FIELDS} for r in rows]
    return [redact(r) for r in rows]


def list_dataengine(kind: str, cluster: str, tenant: str) -> List[Dict[str, Any]]:
    """kind: 'kubernetes_clusters', 'container_registries' or 'mtls' (mTLS: names and ids only)."""
    if kind not in DATAENGINE_KINDS:
        raise ValueError(f"kind must be one of {sorted(DATAENGINE_KINDS)}")
    cluster_address, cluster_info, client, whitelist = _connect(cluster)
    t = resolve_tenant(client, cluster_address, cluster_info, tenant, whitelist)
    return _list_kind(client, kind, _require_guid(t), whitelist)


def create_dataengine_mtls(cluster: str, tenant: str, name: str, ca_b64: str,
                           client_cert_b64: str, client_key_b64: str) -> Dict[str, Any]:
    for arg, value in (('name', name), ('ca_b64', ca_b64), ('client_cert_b64', client_cert_b64),
                       ('client_key_b64', client_key_b64)):
        if not value or not str(value).strip():
            raise ValueError(f"{arg} is required")
    cluster_address, cluster_info, client, whitelist = _connect(cluster)
    t = resolve_tenant(client, cluster_address, cluster_info, tenant, whitelist)
    payload = {
        'name': str(name).strip(),
        'certificate_authority_b64': str(ca_b64).strip(),
        'client_certificate_b64': str(client_cert_b64).strip(),
        'client_key_b64': str(client_key_b64).strip(),
        'tenant_id': t['id'],
    }
    logging.info(f"Creating DataEngine mTLS credentials {payload['name']} tenant={t['name']} on {cluster_address}")
    created = call_vast_api(client, 'dataengine.mtls-authentication-credentials', 'post',
                            params=payload, whitelist=whitelist)
    row = _first(created)
    return {'Cluster': cluster_address, 'Tenant': t['name'], 'Name': payload['name'],
            **{k: row.get(k) for k in MTLS_LIST_FIELDS if k in row}}


def register_kubernetes_cluster(cluster: str, tenant: str, name: str, kube_api_url: str,
                                mtls_name: str, namespaces: Optional[Any] = None) -> Dict[str, Any]:
    """Register a Kubernetes cluster for DataEngine; 'default' is always added to namespaces."""
    if not name or not str(name).strip():
        raise ValueError("name is required")
    parsed = urlparse(str(kube_api_url or '').strip())
    try:
        port = parsed.port
    except ValueError:
        port = None
    if parsed.scheme not in ('http', 'https') or not parsed.hostname or port is None:
        raise ValueError("kube_api_url must be a full URL including the port, e.g. https://10.0.0.1:6443")
    if isinstance(namespaces, list):
        ns = [str(n).strip() for n in namespaces if str(n).strip()]
    else:
        ns = [n.strip() for n in str(namespaces or '').split(',') if n.strip()]
    if 'default' not in ns:
        ns.insert(0, 'default')

    cluster_address, cluster_info, client, whitelist = _connect(cluster)
    t = resolve_tenant(client, cluster_address, cluster_info, tenant, whitelist)
    mtls = _one_by_name(_list_kind(client, 'mtls', _require_guid(t), whitelist),
                        str(mtls_name or '').strip(), 'mTLS credentials')
    payload = {
        'name': str(name).strip(),
        'kube_api_url': str(kube_api_url).strip(),
        'mtls_credentials_guid': mtls['guid'],
        'namespaces': ns,
        'tenant_id': t['id'],
    }
    logging.info(f"Registering Kubernetes cluster {payload['name']} tenant={t['name']} on {cluster_address}")
    created = call_vast_api(client, 'dataengine.kubernetes-clusters', 'post', params=payload,
                            whitelist=whitelist)
    return {'Cluster': cluster_address, 'Tenant': t['name'], **payload, 'Result': _first(created)}


def register_container_registry(cluster: str, tenant: str, name: str, url: str,
                                kubernetes_cluster: str, namespace: str = 'default') -> Dict[str, Any]:
    if not name or not str(name).strip():
        raise ValueError("name is required")
    if not url or not str(url).strip():
        raise ValueError("url is required")
    cluster_address, cluster_info, client, whitelist = _connect(cluster)
    t = resolve_tenant(client, cluster_address, cluster_info, tenant, whitelist)
    kube = _one_by_name(_list_kind(client, 'kubernetes_clusters', _require_guid(t), whitelist),
                        str(kubernetes_cluster or '').strip(), 'Kubernetes cluster')
    if not kube.get('vrn'):
        raise ValueError(f"Kubernetes cluster '{kube.get('name')}' has no vrn yet")
    payload = {
        'name': str(name).strip(),
        'url': str(url).strip(),
        'tenant_id': t['id'],
        'primary_kubernetes_cluster': {
            'kubernetes_cluster_vrn': kube['vrn'],
            'namespace': str(namespace or 'default').strip(),
        },
    }
    logging.info(f"Registering container registry {payload['name']} tenant={t['name']} on {cluster_address}")
    created = call_vast_api(client, 'dataengine.container-registries', 'post', params=payload,
                            whitelist=whitelist)
    return {'Cluster': cluster_address, 'Tenant': t['name'], **payload, 'Result': _first(created)}


def delete_dataengine(kind: str, cluster: str, tenant: str, name: str) -> str:
    if kind not in DATAENGINE_KINDS:
        raise ValueError(f"kind must be one of {sorted(DATAENGINE_KINDS)}")
    cluster_address, cluster_info, client, whitelist = _connect(cluster)
    if 'delete' not in (whitelist.get('dataengine') or []):
        raise ValueError("Access denied: HTTP method 'DELETE' is not allowed for endpoint 'dataengine'.")
    t = resolve_tenant(client, cluster_address, cluster_info, tenant, whitelist)
    t_guid = _require_guid(t)
    label = kind.replace('_', ' ')
    obj = _one_by_name(_list_kind(client, kind, t_guid, whitelist), str(name or '').strip(), label)
    send_write(
        client,
        f"dataengine.{DATAENGINE_KINDS[kind]}.{obj['guid']}",
        'delete',
        params={'tenant_guid': t_guid},
        target=obj,
    )
    return f"Deleted DataEngine {label} {obj['name']} (guid={obj['guid']}) on cluster={cluster_address}"


def list_topics(cluster: str, tenant: str, database_name: Optional[str] = None) -> List[Dict[str, Any]]:
    """List Kafka / Event Broker topics in a tenant (optionally filtered by database_name / broker bucket)."""
    cluster_address, cluster_info, client, whitelist = _connect(cluster)
    t = resolve_tenant(client, cluster_address, cluster_info, tenant, whitelist)
    params: Dict[str, Any] = {'tenant_id': t['id']}
    if database_name and str(database_name).strip():
        params['database_name'] = str(database_name).strip()
    rows = call_vast_api(client, 'topics', 'get', params=params, whitelist=whitelist)
    return [redact(r) for r in rows] if isinstance(rows, list) else []


def create_topic(
    cluster: str,
    tenant: str,
    database_name: str,
    name: str,
    topic_partitions: int = 3,
    retention_ms: int = 21600000,
) -> Dict[str, Any]:
    """Create a Kafka / Event Broker topic in a tenant's broker bucket."""
    if not database_name or not str(database_name).strip():
        raise ValueError("database_name (broker bucket name) is required")
    if not name or not str(name).strip():
        raise ValueError("name is required")
    if int(topic_partitions) < 1:
        raise ValueError("topic_partitions must be >= 1")
    if int(retention_ms) < 1:
        raise ValueError("retention_ms must be >= 1")

    cluster_address, cluster_info, client, whitelist = _connect(cluster)
    t = resolve_tenant(client, cluster_address, cluster_info, tenant, whitelist)
    payload: Dict[str, Any] = {
        'tenant_id': t['id'],
        'database_name': str(database_name).strip(),
        'name': str(name).strip(),
        'topic_partitions': int(topic_partitions),
        'retention_ms': int(retention_ms),
    }
    logging.info(
        f"Creating Event Broker topic name={payload['name']} database={payload['database_name']} "
        f"tenant={t['name']} on {cluster_address}"
    )
    created = call_vast_api(client, 'topics', 'post', params=payload, whitelist=whitelist, target=t)
    row = _first(created)
    return {
        'Cluster': cluster_address,
        'Tenant': t['name'],
        'Database': payload['database_name'],
        'Name': row.get('name', payload['name']),
        'Partitions': row.get('topic_partitions', payload['topic_partitions']),
        'Retention (ms)': row.get('retention_ms', payload['retention_ms']),
    }


def delete_topic(
    cluster: str,
    tenant: str,
    database_name: str,
    name: str,
) -> str:
    """Delete a Kafka / Event Broker topic from a tenant's broker bucket."""
    if not database_name or not str(database_name).strip():
        raise ValueError("database_name (broker bucket name) is required")
    if not name or not str(name).strip():
        raise ValueError("name is required")

    cluster_address, cluster_info, client, whitelist = _connect(cluster)
    if 'delete' not in (whitelist.get('topics') or []):
        raise ValueError("Access denied: HTTP method 'DELETE' is not allowed for endpoint 'topics'.")
    t = resolve_tenant(client, cluster_address, cluster_info, tenant, whitelist)
    payload: Dict[str, Any] = {
        'tenant_id': t['id'],
        'database_name': str(database_name).strip(),
        'name': str(name).strip(),
    }
    logging.info(
        f"Deleting Event Broker topic name={payload['name']} database={payload['database_name']} "
        f"tenant={t['name']} on {cluster_address}"
    )
    send_write(client, 'topics', 'delete', params=payload, target=t)
    return (
        f"Deleted Event Broker topic {payload['name']} from database={payload['database_name']} "
        f"tenant={t['name']} on cluster={cluster_address}"
    )


def delete_schema(
    cluster: str,
    tenant: str,
    database_name: str,
    name: str,
) -> str:
    """Delete a VastDB schema inside a tenant's database / broker bucket."""
    if not database_name or not str(database_name).strip():
        raise ValueError("database_name (broker bucket name) is required")
    if not name or not str(name).strip():
        raise ValueError("name (schema name) is required")

    cluster_address, cluster_info, client, whitelist = _connect(cluster)
    if 'delete' not in (whitelist.get('schemas') or []):
        raise ValueError("Access denied: HTTP method 'DELETE' is not allowed for endpoint 'schemas'.")
    t = resolve_tenant(client, cluster_address, cluster_info, tenant, whitelist)
    payload: Dict[str, Any] = {
        'tenant_id': t['id'],
        'database_name': str(database_name).strip(),
        'name': str(name).strip(),
    }
    logging.info(
        f"Deleting VastDB schema name={payload['name']} database={payload['database_name']} "
        f"tenant={t['name']} on {cluster_address}"
    )
    send_write(client, 'schemas', 'delete', params=payload, target=t)
    return (
        f"Deleted VastDB schema {payload['name']} from database={payload['database_name']} "
        f"tenant={t['name']} on cluster={cluster_address}"
    )
