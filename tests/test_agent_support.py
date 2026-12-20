"""Unit tests for whoami, dry_run, the write guard, DataEngine tenant setup and groups.

A real (Bearer)VASTClient is used with VASTClient.request replaced by a fake VMS, so request paths
are built exactly as in production and nothing touches the network.
"""

from __future__ import annotations

import asyncio
import base64
import inspect
import json
import unittest
from unittest.mock import patch

from vastpy import RESTFailure, VASTClient

from vast_admin_mcp import identity, write_control
from vast_admin_mcp.client import BearerVASTClient, call_vast_api, send_write
from vast_admin_mcp.request_auth import PerRequestTokenRejected
from vast_admin_mcp.write_control import WriteRefused, dry_run, dry_run_result

ADDRESS = 'vms.example'
PER_REQUEST = {'cluster': ADDRESS, 'auth_method': 'per_request'}
WHITELIST = {
    'tenants': ['get', 'post', 'patch', 'delete'], 'views': ['get', 'post', 'delete'], 'vippools': ['get', 'post', 'delete'],
    'viewpolicies': ['get', 'post', 'delete'], 'topics': ['get', 'post', 'delete'], 'schemas': ['get', 'delete'],
    'managers': ['get'], 'groups': ['get', 'post', 'delete'], 'dataengine': ['get', 'post', 'delete'],
    'qospolicies': ['get', 'post'], 'localproviders': ['get'], 'users': ['get', 'post', 'delete'],
}


def jwt(**claims) -> str:
    def part(obj):
        return base64.urlsafe_b64encode(json.dumps(obj).encode()).decode().rstrip('=')
    return f"{part({'alg': 'HS256'})}.{part(claims)}.sig"


TOKEN = jwt(user_id=47, tenant_guid='tg-1', token_type='access')


class FakeVMS:
    """Answers VASTClient.request by (METHOD, path); records every call."""

    def __init__(self, routes=None):
        self.routes = dict(routes or {})
        self.calls = []

    def __call__(self, client, method, fields=None, data=None):
        path = '/' + client._url.replace('api/latest/', '', 1) + '/'
        self.calls.append({'method': method, 'path': path, 'fields': dict(fields or {}), 'data': data})
        answer = self.routes.get((method, path))
        if callable(answer):
            return answer(fields or {}, data)
        if isinstance(answer, Exception):
            raise answer
        return answer if answer is not None else {}

    def writes(self):
        return [c for c in self.calls if c['method'] != 'GET']


def bearer_client() -> BearerVASTClient:
    return BearerVASTClient(address=ADDRESS, token=TOKEN)


class VmsTestCase(unittest.TestCase):
    def setUp(self):
        identity.clear_identity_cache()
        self.vms = FakeVMS()
        p = patch.object(VASTClient, 'request', lambda client, method, fields=None, data=None:
                         self.vms(client, method, fields, data))
        p.start()
        self.addCleanup(p.stop)
        # No guarded_users unless a test configures them.
        self.config = {'clusters': [dict(PER_REQUEST)]}
        p = patch.object(write_control, 'load_config', lambda: self.config)
        p.start()
        self.addCleanup(p.stop)


# --- F: paging ------------------------------------------------------------------------------------

class TestDataEnginePaging(VmsTestCase):
    def test_follows_next_cursor_until_an_empty_page(self):
        pages = {
            None: {'pagination': {'next_cursor': 'A|1'}, 'data': [{'id': 1}, {'id': 2}]},
            'A|1': {'pagination': {'next_cursor': 'A|2'}, 'data': [{'id': 3}]},
            'A|2': {'data': [], 'pagination': None},
        }
        self.vms.routes[('GET', '/dataengine/kubernetes-clusters/')] = lambda f, d: pages[f.get('cursor')]
        rows = call_vast_api(bearer_client(), 'dataengine.kubernetes-clusters', 'get', whitelist=WHITELIST)
        self.assertEqual([r['id'] for r in rows], [1, 2, 3])
        second = self.vms.calls[1]['fields']
        self.assertEqual(second['cursor'], 'A|1')
        self.assertNotIn('page', second)

    def test_stops_on_a_repeated_cursor(self):
        page = {'pagination': {'next_cursor': 'same'}, 'data': [{'id': 1}]}
        self.vms.routes[('GET', '/dataengine/container-registries/')] = page
        rows = call_vast_api(bearer_client(), 'dataengine.container-registries', 'get', whitelist=WHITELIST)
        self.assertEqual(len(rows), 2)
        self.assertEqual(len(self.vms.calls), 2)

    def test_classic_results_paging_unchanged(self):
        self.vms.routes[('GET', '/views/')] = lambda f, d: (
            {'results': [{'id': 1}], 'next': 'more'} if f['page'] == 1 else {'results': [{'id': 2}], 'next': None})
        rows = call_vast_api(bearer_client(), 'views', 'get', whitelist=WHITELIST)
        self.assertEqual([r['id'] for r in rows], [1, 2])


# --- B: dry run -----------------------------------------------------------------------------------

class TestDryRun(VmsTestCase):
    def test_post_is_recorded_not_sent_and_secrets_masked(self):
        body = {'name': 'de-x', 'password': 'p', 'nested': {'client_key_b64': 'k', 'ldap_password': 'q'},
                'items': [{'secret_key': 's'}], 'token': ''}
        with dry_run() as recorded:
            result = call_vast_api(bearer_client(), 'users', 'post', params=body, whitelist=WHITELIST)
        self.assertEqual(result, [{}])
        self.assertEqual(self.vms.writes(), [])
        self.assertEqual(recorded, [{
            'method': 'POST', 'path': '/api/latest/users/',
            'body': {'name': 'de-x', 'password': '***', 'nested': {'client_key_b64': '***', 'ldap_password': '***'},
                     'items': [{'secret_key': '***'}], 'token': ''},
        }])

    def test_get_lookups_still_run(self):
        self.vms.routes[('GET', '/tenants/')] = [{'id': 3, 'name': 't'}]
        with dry_run():
            rows = call_vast_api(bearer_client(), 'tenants', 'get', params={'name': 't'}, whitelist=WHITELIST)
        self.assertEqual(rows, [{'id': 3, 'name': 't'}])

    def test_send_write_paths_and_outside_dry_run_it_sends(self):
        client = bearer_client()
        with dry_run() as recorded:
            self.assertEqual(send_write(client, 'snapshots.12.clone', 'post', {'name': 'c'}), {})
            send_write(client, 'globalsnapstreams.4', 'delete', {'remove_dir': True})
        self.assertEqual([(r['method'], r['path']) for r in recorded], [
            ('POST', '/api/latest/snapshots/12/clone/'), ('DELETE', '/api/latest/globalsnapstreams/4/')])
        self.assertEqual(self.vms.writes(), [])
        send_write(client, 'quotas.9', 'patch', {'hard_limit': 1})
        self.assertEqual([(w['method'], w['path']) for w in self.vms.writes()], [('PATCH', '/quotas/9/')])

    def test_tenant_id_argument_is_part_of_the_recorded_body(self):
        with dry_run() as recorded:
            call_vast_api(bearer_client(), 'views', 'post', params={'path': '/a'}, tenant_id=5, whitelist=WHITELIST)
        self.assertEqual(recorded[0]['body'], {'path': '/a', 'tenant_id': 5})

    def test_disabled_scope_records_nothing(self):
        with dry_run(False) as recorded:
            self.assertIsNone(recorded)
            self.assertFalse(write_control.dry_run_active())

    def test_delete_dynamic_looks_up_then_records_the_delete(self):
        from vast_admin_mcp import delete_functions
        self.vms.routes[('GET', '/vippools/')] = [{'id': 7, 'name': 'de-pool'}]
        with patch.object(delete_functions, 'load_config', return_value={'clusters': []}), \
                patch.object(delete_functions, 'resolve_cluster_identifier', return_value=(ADDRESS, PER_REQUEST, None)), \
                patch.object(delete_functions, 'create_vast_client', return_value=bearer_client()), \
                patch.object(delete_functions, 'get_api_whitelist', return_value=WHITELIST):
            with dry_run() as recorded:
                delete_functions.delete_dynamic('vippools', cluster=ADDRESS, name='de-pool')
        self.assertEqual(recorded, [{'method': 'DELETE', 'path': '/api/latest/vippools/7/', 'body': {}}])
        self.assertEqual(self.vms.writes(), [])

    def test_create_tenant_dry_run_result(self):
        from vast_admin_mcp import create_functions
        from vast_admin_mcp.mcp_server import _run_write
        with patch.object(create_functions, 'load_config', return_value={'clusters': []}), \
                patch.object(create_functions, 'resolve_cluster_identifier', return_value=(ADDRESS, PER_REQUEST, None)), \
                patch.object(create_functions, 'create_vast_client', return_value=bearer_client()), \
                patch.object(create_functions, 'get_api_whitelist', return_value=WHITELIST):
            result = _run_write(True, create_functions.create_tenant, cluster=ADDRESS, name='de-t',
                                client_ip_ranges='10.0.0.1-10.0.0.9')
        self.assertEqual(result, dry_run_result([{
            'method': 'POST', 'path': '/api/latest/tenants/',
            'body': {'name': 'de-t', 'client_ip_ranges': [['10.0.0.1', '10.0.0.9']]}}]))
        self.assertEqual(self.vms.writes(), [])


# --- A: whoami ------------------------------------------------------------------------------------

MANAGER = {'id': 47, 'username': 'agent-test-a', 'user_type': 'TENANT_ADMIN', 'tenant_id': 9,
           'tenant': {'id': 9, 'name': 'dataengine-sandbox'}, 'roles': [{'id': 1, 'name': 'de-agent-test-ro'}]}


class TestWhoami(VmsTestCase):
    def test_per_request_token_asks_vms_for_its_own_user(self):
        self.vms.routes[('GET', '/managers/47/')] = MANAGER
        ident = identity.identify(bearer_client(), ADDRESS, PER_REQUEST, WHITELIST)
        self.assertEqual(ident, {
            'cluster': ADDRESS, 'username': 'agent-test-a', 'user_type': 'TENANT_ADMIN', 'tenant_id': 9,
            'tenant_name': 'dataengine-sandbox', 'roles': ['de-agent-test-ro'], 'auth': 'per_request',
            'tenant_guid': 'tg-1'})
        identity.identify(bearer_client(), ADDRESS, PER_REQUEST, WHITELIST)
        self.assertEqual(len(self.vms.calls), 1, 'identity is cached per token')

    def test_rejected_token_is_not_an_identity(self):
        self.vms.routes[('GET', '/managers/47/')] = PerRequestTokenRejected('refused')
        with self.assertRaises(PerRequestTokenRejected):
            identity.identify(bearer_client(), ADDRESS, PER_REQUEST, WHITELIST)

    def test_token_without_user_id(self):
        client = BearerVASTClient(address=ADDRESS, token=jwt(token_type='access'))
        with self.assertRaises(ValueError):
            identity.identify(client, ADDRESS, PER_REQUEST, WHITELIST)

    def test_stored_credentials_look_up_the_configured_user(self):
        self.vms.routes[('GET', '/managers/')] = {'results': [MANAGER, {**MANAGER, 'username': 'other'}], 'next': None}
        client = VASTClient(address=ADDRESS, user='agent-test-a', password='x')
        ident = identity.identify(client, ADDRESS, {'cluster': ADDRESS, 'username': 'agent-test-a'}, WHITELIST)
        self.assertEqual((ident['username'], ident['auth']), ('agent-test-a', 'stored'))
        self.assertEqual(self.vms.calls[0]['fields']['username'], 'agent-test-a')

    def test_api_token_clusters_are_refused(self):
        client = VASTClient(address=ADDRESS, token='t')
        with self.assertRaises(ValueError):
            identity.identify(client, ADDRESS, {'cluster': ADDRESS, 'auth_method': 'api_token'}, WHITELIST)


# --- C: guard -------------------------------------------------------------------------------------

class TestGuard(VmsTestCase):
    def setUp(self):
        super().setUp()
        self.config = {'clusters': [{**PER_REQUEST, 'guarded_users': {'svc-de-agent': {
            'allowed_endpoints': ['tenants', 'views', 'vippools', 'groups', 'dataengine', 'users'],
            'name_prefix_header': 'X-Run-Prefix',
            'name_prefix_pattern': '^de-[a-z0-9-]+$',
        }}}]}
        self.user = 'svc-de-agent'
        self.headers = {'x-run-prefix': 'de-run1'}
        for target, value in (('vast_admin_mcp.identity.identify', lambda *a, **k: {'username': self.user}),
                              ('vast_admin_mcp.write_control._request_headers', lambda: self.headers)):
            p = patch(target, value)
            p.start()
            self.addCleanup(p.stop)

    def post(self, endpoint, body, **kw):
        return call_vast_api(bearer_client(), endpoint, 'post', params=body, whitelist=WHITELIST, **kw)

    def assertRefused(self, fn, reason):
        with self.assertRaises(WriteRefused) as ctx:
            fn()
        self.assertIn(reason, str(ctx.exception))
        self.assertEqual(self.vms.writes(), [])

    def test_allowed_write_is_sent(self):
        self.post('views', {'path': '/s3/de-run1-data'})
        self.post('vippools', {'name': 'de-run1-pool'})
        self.assertEqual(len(self.vms.writes()), 2)

    def test_endpoint_not_allowed(self):
        self.assertRefused(lambda: self.post('qospolicies', {'name': 'de-run1-q'}), 'not in allowed_endpoints')

    def test_always_refused_endpoints(self):
        self.config['clusters'][0]['guarded_users']['svc-de-agent']['allowed_endpoints'].append('managers')
        self.assertRefused(lambda: send_write(bearer_client(), 'managers', 'post', {'name': 'de-run1-m'}),
                           'can never be changed')

    def test_tenant_delete_refused(self):
        self.assertRefused(lambda: send_write(bearer_client(), 'tenants.3', 'delete', target={'name': 'de-run1-t'}),
                           'tenants can never be deleted')

    def test_missing_or_bad_prefix_header(self):
        self.headers = {}
        self.assertRefused(lambda: self.post('views', {'path': '/de-run1-a'}), 'no X-Run-Prefix header')
        self.headers = {'x-run-prefix': 'prod'}
        self.assertRefused(lambda: self.post('views', {'path': '/prod-a'}), 'does not match')

    def test_name_without_the_prefix(self):
        self.assertRefused(lambda: self.post('vippools', {'name': 'shared-pool'}), "does not start with the run prefix")

    def test_delete_checks_the_existing_object(self):
        self.assertRefused(lambda: send_write(bearer_client(), 'vippools.7', 'delete', target={'name': 'shared'}),
                           "'shared' does not start")
        send_write(bearer_client(), 'vippools.8', 'delete', target={'name': 'de-run1-pool'})
        self.assertEqual(len(self.vms.writes()), 1)

    def test_parent_object_name_is_checked(self):
        self.assertRefused(lambda: self.post('users.5.access_keys', {'tenant_id': 1}, target={'name': 'alice'}),
                           "'alice' does not start")

    def test_object_named_like_the_guarded_user(self):
        self.assertRefused(lambda: self.post('users', {'name': 'de-run1-svc-de-agent'}), 'named like the guarded user')

    def test_unnamed_object_refused(self):
        self.assertRefused(lambda: self.post('dataengine.setup-provisioning', {'tenant_guid': 'g'}),
                           "name can't be determined")

    def test_dry_runs_are_checked_too(self):
        with dry_run() as recorded:
            self.assertRefused(lambda: self.post('vippools', {'name': 'shared'}), 'does not start')
        self.assertEqual(recorded, [])

    def test_unguarded_users_and_unconfigured_clusters_are_unaffected(self):
        self.user = 'alice'
        self.post('qospolicies', {'name': 'anything'})
        self.user = 'svc-de-agent'
        self.config['clusters'][0].pop('guarded_users')
        self.post('qospolicies', {'name': 'anything'})
        self.assertEqual(len(self.vms.writes()), 2)

    def test_unidentifiable_caller_is_refused_when_guard_configured(self):
        def boom(*a, **k):
            raise ValueError('no token')
        with patch('vast_admin_mcp.identity.identify', boom):
            self.assertRefused(lambda: self.post('views', {'path': '/de-run1-a'}), "can't be identified")


# --- D: DataEngine tenant setup -------------------------------------------------------------------

class TestDataEngine(VmsTestCase):
    def setUp(self):
        super().setUp()
        from vast_admin_mcp import dataengine_functions as de
        self.de = de
        p = patch.object(de, '_connect', lambda cluster: (ADDRESS, PER_REQUEST, bearer_client(), WHITELIST))
        p.start()
        self.addCleanup(p.stop)
        self.vms.routes[('GET', '/tenants/')] = {'results': [{'id': 9, 'name': 'sandbox', 'guid': 'tg-9'}], 'next': None}
        self.vms.routes[('GET', '/dataengine/mtls-authentication-credentials/')] = {
            'pagination': None, 'data': [{'id': 1, 'guid': 'm-1', 'name': 'kube-mtls', 'tenant_guid': 'tg-9',
                                          'client_key_b64': 'KEY', 'client_certificate_b64': 'CERT'}]}
        self.vms.routes[('GET', '/dataengine/kubernetes-clusters/')] = {
            'pagination': None, 'data': [{'id': 2, 'guid': 'k-1', 'name': 'kube', 'vrn': 'vast:dataengine:kubernetes-clusters:kube',
                                          'tenant_guid': 'tg-9'}, {'id': 3, 'guid': 'k-x', 'name': 'other', 'tenant_guid': 'tg-x'}]}

    def test_enable_dataengine_body(self):
        self.vms.routes[('POST', '/dataengine/setup-provisioning/')] = {'status': 'in_progress'}
        result = self.de.enable_dataengine(ADDRESS, 'sandbox', 'engine-broker', 'default-topic', 'dlq')
        self.assertEqual(result['Status'], {'status': 'in_progress'})
        self.assertEqual(self.vms.writes()[0]['data'], {
            'tenant_guid': 'tg-9', 'kafka_broker': {'type': 'Internal', 'name': 'engine-broker'},
            'default_topic_name': 'default-topic', 'dead_letter_topic_name': 'dlq'})

    def test_tenant_admin_falls_back_to_its_own_tenant(self):
        self.vms.routes[('GET', '/tenants/')] = RESTFailure('GET', 'api/latest/tenants', {}, 403, b'forbidden')
        self.vms.routes[('GET', '/managers/47/')] = {**MANAGER, 'tenant': {'id': 9, 'name': 'sandbox'}}
        self.vms.routes[('GET', '/dataengine/setup-provisioning/')] = {'status': 'completed'}
        self.assertEqual(self.de.dataengine_status(ADDRESS, 'sandbox')['Status'], {'status': 'completed'})
        self.assertEqual(self.vms.calls[-1]['fields']['tenant_guid'], 'tg-1')
        with self.assertRaises(ValueError) as ctx:
            self.de.dataengine_status(ADDRESS, 'someone-else')
        self.assertIn("can't read tenant", str(ctx.exception))

    def test_mtls_list_never_shows_key_material(self):
        rows = self.de.list_dataengine('mtls', ADDRESS, 'sandbox')
        self.assertEqual(rows[0]['name'], 'kube-mtls')
        self.assertNotIn('client_key_b64', json.dumps(rows))
        self.assertNotIn('KEY', json.dumps(rows))

    def test_lists_keep_only_the_tenants_objects(self):
        rows = self.de.list_dataengine('kubernetes_clusters', ADDRESS, 'sandbox')
        self.assertEqual([r['name'] for r in rows], ['kube'])
        self.assertEqual(self.vms.calls[-1]['fields']['tenant_guid'], 'tg-9')

    def test_create_mtls_dry_run_masks_the_values(self):
        with dry_run() as recorded:
            self.de.create_dataengine_mtls(ADDRESS, 'sandbox', 'kube-mtls', 'CA', 'CERT', 'KEY')
        self.assertEqual(recorded[0]['path'], '/api/latest/dataengine/mtls-authentication-credentials/')
        self.assertEqual(recorded[0]['body'], {
            'name': 'kube-mtls', 'certificate_authority_b64': '***', 'client_certificate_b64': '***',
            'client_key_b64': '***', 'tenant_id': 9})

    def test_register_kubernetes_cluster_adds_default_and_resolves_mtls(self):
        with dry_run() as recorded:
            self.de.register_kubernetes_cluster(ADDRESS, 'sandbox', 'kube2', 'https://10.0.0.1:6443', 'kube-mtls', 'apps')
        self.assertEqual(recorded[0]['body'], {
            'name': 'kube2', 'kube_api_url': 'https://10.0.0.1:6443', 'mtls_credentials_guid': 'm-1',
            'namespaces': ['default', 'apps'], 'tenant_id': 9})

    def test_kube_api_url_needs_a_port(self):
        with self.assertRaises(ValueError):
            self.de.register_kubernetes_cluster(ADDRESS, 'sandbox', 'k', 'https://10.0.0.1', 'kube-mtls')
        self.assertEqual(self.vms.calls, [])

    def test_register_container_registry_resolves_the_vrn(self):
        with dry_run() as recorded:
            self.de.register_container_registry(ADDRESS, 'sandbox', 'harbor', 'harbor.example.com', 'kube')
        self.assertEqual(recorded[0]['body']['primary_kubernetes_cluster'], {
            'kubernetes_cluster_vrn': 'vast:dataengine:kubernetes-clusters:kube', 'namespace': 'default'})

    def test_delete_by_name_uses_the_guid(self):
        with dry_run() as recorded:
            self.de.delete_dataengine('kubernetes_clusters', ADDRESS, 'sandbox', 'kube')
        self.assertEqual(recorded, [{
            'method': 'DELETE',
            'path': '/api/latest/dataengine/kubernetes-clusters/k-1/',
            'body': {'tenant_guid': 'tg-9'},
        }])
        with self.assertRaises(ValueError):
            self.de.delete_dataengine('kubernetes_clusters', ADDRESS, 'sandbox', 'other')


# --- E: groups ------------------------------------------------------------------------------------

class TestCreateGroup(VmsTestCase):
    def test_group_goes_to_the_tenants_local_provider(self):
        from vast_admin_mcp import create_functions
        self.vms.routes[('GET', '/localproviders/')] = {'results': [
            {'id': 1, 'name': 'default', 'assigned_tenants_preview': 'default'},
            {'id': 4, 'name': 'lp-sandbox', 'assigned_tenants_preview': 'sandbox'}], 'next': None}
        with patch.object(create_functions, 'load_config', return_value={'clusters': []}), \
                patch.object(create_functions, 'resolve_cluster_identifier', return_value=(ADDRESS, PER_REQUEST, None)), \
                patch.object(create_functions, 'create_vast_client', return_value=bearer_client()), \
                patch.object(create_functions, 'get_api_whitelist', return_value=WHITELIST):
            with dry_run() as recorded:
                result = create_functions.create_group(ADDRESS, 'de-run1-devs', 5001, tenant='sandbox')
        self.assertEqual(recorded, [{'method': 'POST', 'path': '/api/latest/groups/',
                                     'body': {'name': 'de-run1-devs', 'gid': 5001, 'local_provider_id': 4}}])
        self.assertEqual(result['Local Provider'], 'lp-sandbox')


class TestDataEngineTenantSetupParams(VmsTestCase):
    def _patch_create(self, create_functions):
        return (
            patch.object(create_functions, 'load_config', return_value={'clusters': []}),
            patch.object(create_functions, 'resolve_cluster_identifier', return_value=(ADDRESS, PER_REQUEST, None)),
            patch.object(create_functions, 'create_vast_client', return_value=bearer_client()),
            patch.object(create_functions, 'get_api_whitelist', return_value=WHITELIST),
        )

    def test_create_tenant_with_local_provider_and_app_group(self):
        from vast_admin_mcp import create_functions
        p1, p2, p3, p4 = self._patch_create(create_functions)
        with p1, p2, p3, p4, dry_run() as recorded:
            res = create_functions.create_tenant(
                ADDRESS, 'de-lab', local_provider='1', application_users_group_name='de-lab-group'
            )
        self.assertEqual(recorded, [{
            'method': 'POST',
            'path': '/api/latest/tenants/',
            'body': {
                'name': 'de-lab',
                'local_provider_id': 1,
                'application_users_group_name': 'de-lab-group',
            },
        }])
        self.assertEqual(res['Application Users Group'], 'de-lab-group')
        self.assertEqual(res['Local Provider ID'], 1)

    def test_create_user_with_gids_and_bucket_permissions(self):
        from vast_admin_mcp import create_functions
        p1, p2, p3, p4 = self._patch_create(create_functions)
        with p1, p2, p3, p4, dry_run() as recorded:
            res = create_functions.create_user(
                ADDRESS, 'de-lab-user', 123456, local_provider='1',
                gids='854321', leading_gid=854321,
                allow_create_bucket=True, allow_delete_bucket=True,
            )
        self.assertEqual(recorded, [{
            'method': 'POST',
            'path': '/api/latest/users/',
            'body': {
                'name': 'de-lab-user',
                'uid': 123456,
                'local_provider_id': 1,
                'gids': [854321],
                'leading_gid': 854321,
                'allow_create_bucket': True,
                'allow_delete_bucket': True,
            },
        }])
        self.assertEqual(res['GIDs'], [854321])

    def test_create_vippool_with_domain_name(self):
        from vast_admin_mcp import create_functions
        self.vms.routes[('GET', '/tenants/')] = {'results': [{'id': 20, 'name': 'de-lab'}], 'next': None}
        p1, p2, p3, p4 = self._patch_create(create_functions)
        with p1, p2, p3, p4, dry_run() as recorded:
            create_functions.create_vippool(
                ADDRESS, 'de-lab-pool', '172.200.205.13-172.200.205.18',
                tenant='de-lab', domain_name='de-lab-vippool',
            )
        self.assertEqual(recorded[0]['body']['domain_name'], 'de-lab-vippool')
        self.assertEqual(recorded[0]['body']['tenant_id'], 20)

    def test_create_viewpolicy_with_s3_visibility_groups(self):
        from vast_admin_mcp import create_functions
        self.vms.routes[('GET', '/tenants/')] = {'results': [{'id': 20, 'name': 'de-lab'}], 'next': None}
        p1, p2, p3, p4 = self._patch_create(create_functions)
        with p1, p2, p3, p4, dry_run() as recorded:
            create_functions.create_viewpolicy(
                ADDRESS, 'de-lab-s3-policy', tenant='de-lab',
                s3_visibility_groups='de-lab-group',
            )
        self.assertEqual(recorded[0]['body']['s3_visibility_groups'], ['de-lab-group'])

    def test_create_view_with_kafka_unencrypted_flags(self):
        from vast_admin_mcp import create_functions
        self.vms.routes[('GET', '/tenants/')] = {'results': [{'id': 20, 'name': 'de-lab'}], 'next': None}
        self.vms.routes[('GET', '/viewpolicies/')] = {'results': [{'id': 122, 'name': 'de-lab-s3-policy'}], 'next': None}
        self.vms.routes[('GET', '/vippools/')] = {'results': [{'id': 26, 'name': 'de-lab-pool'}], 'next': None}
        p1, p2, p3, p4 = self._patch_create(create_functions)
        with p1, p2, p3, p4, dry_run() as recorded:
            create_functions.create_view(
                ADDRESS, tenant='de-lab', path='/de-lab-broker',
                protocols='S3,DATABASE,KAFKA', bucket='de-lab-broker',
                bucket_owner='de-lab-user', policy='de-lab-s3-policy',
                kafka_vip_pools='de-lab-pool', name='de-lab-broker',
                is_kafka_unencrypted_conn_allowed=True,
                kafka_unencrypted_auth_mechanism='NONE',
                kafka_is_authorization_required=False,
            )
        body = recorded[0]['body']
        self.assertEqual(body['protocols'], ['S3', 'DATABASE', 'KAFKA'])
        self.assertEqual(body['kafka_vip_pools'], [26])
        self.assertTrue(body['is_kafka_unencrypted_conn_allowed'])
        self.assertEqual(body['kafka_unencrypted_auth_mechanism'], 'NONE')
        self.assertFalse(body['kafka_is_authorization_required'])

    def test_list_and_create_topic(self):
        from vast_admin_mcp import dataengine_functions as de
        self.vms.routes[('GET', '/tenants/')] = {'results': [{'id': 20, 'name': 'de-lab', 'guid': 'tg-20'}], 'next': None}
        self.vms.routes[('GET', '/topics/')] = {'results': [{'name': 'de-main', 'database_name': 'de-lab-broker'}], 'next': None}
        with patch.object(de, '_connect', return_value=(ADDRESS, PER_REQUEST, bearer_client(), WHITELIST)):
            rows = de.list_topics(ADDRESS, 'de-lab', database_name='de-lab-broker')
            self.assertEqual(rows, [{'name': 'de-main', 'database_name': 'de-lab-broker'}])
            with dry_run() as recorded:
                res = de.create_topic(ADDRESS, 'de-lab', 'de-lab-broker', 'de-main', topic_partitions=4, retention_ms=21600000)
        self.assertEqual(recorded, [{
            'method': 'POST',
            'path': '/api/latest/topics/',
            'body': {
                'tenant_id': 20,
                'database_name': 'de-lab-broker',
                'name': 'de-main',
                'topic_partitions': 4,
                'retention_ms': 21600000,
            },
        }])
        self.assertEqual(res['Partitions'], 4)

    def test_delete_topic_and_schema(self):
        from vast_admin_mcp import dataengine_functions as de
        self.vms.routes[('GET', '/tenants/')] = {'results': [{'id': 20, 'name': 'de-lab', 'guid': 'tg-20'}], 'next': None}
        with patch.object(de, '_connect', return_value=(ADDRESS, PER_REQUEST, bearer_client(), WHITELIST)):
            with dry_run() as recorded:
                de.delete_topic(ADDRESS, 'de-lab', 'de-lab-broker', 'de-main')
                de.delete_schema(ADDRESS, 'de-lab', 'de-lab-broker', 'de_schema')
        self.assertEqual(recorded, [
            {
                'method': 'DELETE',
                'path': '/api/latest/topics/',
                'body': {'tenant_id': 20, 'database_name': 'de-lab-broker', 'name': 'de-main'},
            },
            {
                'method': 'DELETE',
                'path': '/api/latest/schemas/',
                'body': {'tenant_id': 20, 'database_name': 'de-lab-broker', 'name': 'de_schema'},
            },
        ])

    def test_delete_tenant_and_refuse_default(self):
        from vast_admin_mcp import create_functions
        self.vms.routes[('GET', '/tenants/')] = {'results': [{'id': 39, 'name': 'de-lab'}], 'next': None}
        p1, p2, p3, p4 = self._patch_create(create_functions)
        with self.assertRaises(ValueError):
            create_functions.delete_tenant(ADDRESS, 'default')
        with p1, p2, p3, p4, dry_run() as recorded:
            create_functions.delete_tenant(ADDRESS, 'de-lab', force=True)
        self.assertEqual(recorded, [{
            'method': 'DELETE',
            'path': '/api/latest/tenants/39/',
            'body': {'force': True},
        }])


# --- MCP registration -----------------------------------------------------------------------------

NEW_READ_TOOLS = {'whoami_vast', 'dataengine_status_vast', 'list_dataengine_kubernetes_clusters_vast',
                  'list_dataengine_container_registries_vast', 'list_dataengine_mtls_vast', 'list_groups_vast',
                  'list_topics_vast'}
NEW_WRITE_TOOLS = {'create_group_vast', 'delete_groups_vast', 'enable_dataengine_vast', 'create_dataengine_mtls_vast',
                   'register_kubernetes_cluster_vast', 'register_container_registry_vast',
                   'delete_dataengine_kubernetes_clusters_vast', 'delete_dataengine_container_registries_vast',
                   'delete_dataengine_mtls_vast', 'create_topic_vast', 'delete_topic_vast',
                   'delete_schema_vast', 'delete_tenant_vast'}


class TestRegistration(unittest.TestCase):
    def _tools(self, read_write: bool):
        from vast_admin_mcp import mcp_server
        tools = {}

        class FakeFastMCP:
            def __init__(self, *args, **kwargs):
                pass

            def custom_route(self, *args, **kwargs):
                return lambda func: func

            def tool(self, *args, **kwargs):
                name = kwargs.get('name') or (args[0] if args else None)
                return lambda func: tools.setdefault(name, func)

            def run(self, **kwargs):
                return None

        with patch.object(mcp_server, 'FastMCP', FakeFastMCP):
            mcp_server.start_mcp(read_write=read_write, transport='stdio')
        return tools

    def test_read_only_adds_only_read_tools(self):
        names = set(self._tools(False))
        self.assertTrue(NEW_READ_TOOLS <= names, NEW_READ_TOOLS - names)
        self.assertEqual(NEW_WRITE_TOOLS & names, set())

    def test_every_write_tool_takes_dry_run(self):
        tools = self._tools(True)
        self.assertTrue(NEW_WRITE_TOOLS <= set(tools), NEW_WRITE_TOOLS - set(tools))
        writes = {n: f for n, f in tools.items() if n and n.split('_')[0] in ('create', 'delete', 'enable', 'register')}
        missing = [n for n, f in writes.items() if 'dry_run' not in inspect.signature(f).parameters]
        self.assertEqual(missing, [])

    def test_generated_delete_tool_dry_run(self):
        from vast_admin_mcp import delete_functions
        tool = self._tools(True)['delete_groups_vast']
        sent = []
        with patch.object(delete_functions, 'load_config', return_value={'clusters': []}), \
                patch.object(delete_functions, 'resolve_cluster_identifier', return_value=(ADDRESS, PER_REQUEST, None)), \
                patch.object(delete_functions, 'create_vast_client', return_value=bearer_client()), \
                patch.object(delete_functions, 'get_api_whitelist', return_value=WHITELIST), \
                patch.object(write_control, 'load_config', return_value={'clusters': []}), \
                patch.object(VASTClient, 'request', lambda c, m, fields=None, data=None:
                             sent.append(m) or {'results': [{'id': 3, 'name': 'devs'}], 'next': None}):
            result = asyncio.run(tool(cluster=ADDRESS, name='devs', dry_run=True))
        self.assertEqual(json.loads(result.content[0].text), dry_run_result(
            [{'method': 'DELETE', 'path': '/api/latest/groups/3/', 'body': {}}]))
        self.assertEqual(sent, ['GET'])


if __name__ == '__main__':
    unittest.main()
