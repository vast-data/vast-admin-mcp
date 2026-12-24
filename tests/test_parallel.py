#!/usr/bin/env python3
"""Unit tests for parallel list API helpers and per-row fan-out."""

import sys
import time
import unittest
from pathlib import Path
from unittest.mock import MagicMock, patch

sys.path.insert(0, str(Path(__file__).parent.parent / "src"))

from vast_admin_mcp.parallel import gather_lists_parallel, map_parallel


class TestMapParallel(unittest.TestCase):
    def test_preserves_order(self):
        def slow_square(n):
            # Larger inputs finish first if unordered; order must still match input.
            time.sleep(0.02 * (5 - n))
            return n * n

        out = map_parallel([1, 2, 3, 4], slow_square, max_workers=4, label='test-order')
        self.assertEqual(out, [1, 4, 9, 16])

    def test_serial_for_single_item(self):
        calls = []

        def fn(x):
            calls.append(x)
            return x

        self.assertEqual(map_parallel([7], fn, max_workers=8, label='one'), [7])
        self.assertEqual(calls, [7])

    def test_gather_lists(self):
        out = gather_lists_parallel(
            [1, 2, 3],
            lambda n: [n, n * 10],
            max_workers=3,
            label='gather',
        )
        self.assertEqual(out, [1, 10, 2, 20, 3, 30])

    def test_propagates_exception(self):
        def boom(n):
            if n == 2:
                raise ValueError('fail-2')
            return n

        with self.assertRaises(ValueError):
            map_parallel([1, 2, 3], boom, max_workers=3, label='boom')


class TestPerRowParallel(unittest.TestCase):
    def test_executor_runs_per_row_jobs_concurrently(self):
        from vast_admin_mcp.command_executor import CommandExecutor
        from vast_admin_mcp.template_parser import TemplateParser

        parser = MagicMock(spec=TemplateParser)
        parser.get_per_row_endpoints.return_value = [
            {'name': 'capacity', 'query': ['tentant_id=$id', 'path=/']}
        ]
        parser.get_api_whitelist.return_value = {'capacity': ['get']}

        client = MagicMock()
        executor = CommandExecutor(parser, cluster='v144', client=client)
        base = [{'id': i, 'name': f't{i}'} for i in range(1, 9)]

        started = {}
        barrier = {'count': 0, 'max': 0}

        def fake_call(client, endpoint, method='get', params=None, tenant_id=None, whitelist=None):
            tid = params.get('tentant_id')
            started[tid] = time.perf_counter()
            barrier['count'] += 1
            barrier['max'] = max(barrier['max'], barrier['count'])
            time.sleep(0.05)
            barrier['count'] -= 1
            return [{'root_data': [tid, 0, 0]}]

        with patch.object(executor, '_cluster_config', return_value={
            'cluster': 'v144', 'user_type': 'SUPER_ADMIN', 'vast_version': '5.5.0.0'
        }), patch('vast_admin_mcp.command_executor.call_vast_api', side_effect=fake_call), \
             patch('vast_admin_mcp.command_executor.row_workers', return_value=8):
            t0 = time.perf_counter()
            out = executor._execute_per_row_endpoints('tenants', base, {})
            elapsed = time.perf_counter() - t0

        self.assertEqual(len(out), 8)
        self.assertEqual(out[0]['capacity']['root_data'][0], 1)
        # Serial would be ~0.4s; parallel should finish much sooner and overlap work.
        self.assertLess(elapsed, 0.25)
        self.assertGreaterEqual(barrier['max'], 2)


if __name__ == '__main__':
    unittest.main()
