#!/usr/bin/env python3
"""Tenant-admin paths for list_clusters and list_tenants (no cluster-privilege APIs)."""

import sys
import unittest
from pathlib import Path
from unittest.mock import MagicMock, patch

sys.path.insert(0, str(Path(__file__).parent.parent / "src"))

from vast_admin_mcp.client import has_cluster_privileges
from vast_admin_mcp.functions import _list_cluster_tenant_admin, list_clusters
from vast_admin_mcp.identity import resolve_own_tenant


TA_CLUSTER = {
    'cluster': 'v97',
    'cluster_name': 'vast97-var',
    'tenant': 'tenant1',
    'user_type': 'TENANT_ADMIN',
    'vast_version': '5.5.6.0',
    'auth_method': 'password',
    'username': 'tenant1admin',
}

SA_CLUSTER = {
    'cluster': 'v144',
    'cluster_name': 'vast144-var',
    'tenant': 'default',
    'user_type': 'SUPER_ADMIN',
    'vast_version': '5.5.1.1',
}


class TestHasClusterPrivileges(unittest.TestCase):
    def test_super_admin(self):
        self.assertTrue(has_cluster_privileges(SA_CLUSTER))

    def test_tenant_admin(self):
        self.assertFalse(has_cluster_privileges(TA_CLUSTER))

    def test_legacy_treated_as_privileged(self):
        self.assertTrue(has_cluster_privileges({
            'user_type': 'TENANT_ADMIN',
            'vast_version': '5.2.0.1',
        }))


class TestListClustersTenantAdmin(unittest.TestCase):
    def test_limited_row_from_dashboard_status(self):
        client = MagicMock()
        client.dashboard.status.get.return_value = {
            'clusters': [{
                'name': 'vast97-var',
                'state': 'ONLINE',
                'build': 'team-integration-5-5-6-2996019-ndu',
            }]
        }
        config = {'clusters': [dict(TA_CLUSTER)]}
        with patch('vast_admin_mcp.functions.create_vast_client', return_value=client):
            row = _list_cluster_tenant_admin(dict(TA_CLUSTER), config)

        self.assertEqual(row['Cluster'], 'vast97-var')
        self.assertEqual(row['State'], 'ONLINE')
        self.assertEqual(row['Version'], 'team-integration-5-5-6-2996019-ndu')
        self.assertEqual(row['Usable Used'], 'N/A')
        self.assertEqual(row['IOPS'], 'N/A')
        self.assertEqual(row['Throughput'], 'N/A')
        # Must not call cluster-privilege /clusters
        client.clusters.get.assert_not_called()

    def test_list_clusters_includes_tenant_admin_without_clusters_api(self):
        config = {'clusters': [dict(SA_CLUSTER), dict(TA_CLUSTER)]}
        sa_client = MagicMock()
        ta_client = MagicMock()
        ta_client.dashboard.status.get.return_value = {
            'clusters': [{'name': 'vast97-var', 'state': 'ONLINE', 'build': '5.5.6.0'}]
        }

        def create_client(address):
            return sa_client if address == 'v144' else ta_client

        with patch('vast_admin_mcp.functions.load_config', return_value=config), \
             patch('vast_admin_mcp.functions.create_vast_client', side_effect=create_client), \
             patch('vast_admin_mcp.functions.call_vast_api', return_value=[{
                 'name': 'vast144-var',
                 'state': 'ONLINE',
                 'sw_version': '5.5.1.1',
                 'uptime': '1 day',
                 'rd_iops': 1, 'wr_iops': 1,
                 'rd_bw': 1000, 'wr_bw': 1000,
                 'physical_space_in_use': 0,
                 'logical_space_in_use': 0,
                 'free_physical_space': 0,
                 'free_logical_space': 0,
             }]), \
             patch('vast_admin_mcp.functions.get_api_whitelist', return_value={'clusters': ['get']}):
            rows = list_clusters()

        names = [r['Cluster'] for r in rows]
        self.assertIn('vast144-var', names)
        self.assertIn('vast97-var', names)
        ta_row = next(r for r in rows if r['Cluster'] == 'vast97-var')
        self.assertEqual(ta_row['State'], 'ONLINE')
        self.assertEqual(ta_row['Usable Capacity'], 'N/A')


class TestResolveOwnTenant(unittest.TestCase):
    def test_from_login(self):
        client = MagicMock()
        client.login.get.return_value = {
            'username': 'tenant1admin',
            'user_type': 'TENANT_ADMIN',
            'tenant_id': 3,
            'tenant': {'id': 3, 'name': 'tenant1'},
        }
        own = resolve_own_tenant(client, 'v97', TA_CLUSTER)
        self.assertEqual(own, {'id': 3, 'name': 'tenant1', 'guid': None})

    def test_falls_back_to_config_tenant(self):
        client = MagicMock()
        client.login.get.side_effect = Exception('login failed')
        with patch('vast_admin_mcp.identity.identify', side_effect=ValueError('no managers')):
            own = resolve_own_tenant(client, 'v97', TA_CLUSTER)
        self.assertEqual(own, {'id': None, 'name': 'tenant1', 'guid': None})


class TestListTenantsTenantAdmin(unittest.TestCase):
    def test_executor_skips_tenants_api_for_tenant_admin(self):
        from vast_admin_mcp.command_executor import CommandExecutor
        from vast_admin_mcp.template_parser import TemplateParser

        parser = MagicMock(spec=TemplateParser)
        parser.get_api_whitelist.return_value = {'tenants': ['get'], 'capacity': ['get']}
        client = MagicMock()
        client.login.get.return_value = {
            'tenant_id': 3,
            'tenant': {'id': 3, 'name': 'tenant1'},
        }
        executor = CommandExecutor(parser, cluster='v97', client=client)

        with patch.object(executor, '_cluster_config', return_value=dict(TA_CLUSTER)), \
             patch('vast_admin_mcp.command_executor.call_vast_api') as call_api:
            api_data = executor._execute_api_calls('tenants', {'tenants': {}})

        self.assertEqual(api_data['tenants'], [{'id': 3, 'name': 'tenant1', 'guid': None}])
        call_api.assert_not_called()


if __name__ == '__main__':
    unittest.main()
