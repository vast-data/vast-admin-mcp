"""Unit tests for data-protection enricher (multistream + sync-stats)."""

from __future__ import annotations

import os
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from unittest.mock import MagicMock, patch

from vast_admin_mcp.enrichers import get_enricher, list_enricher_names
from vast_admin_mcp.enrichers.data_protection import (
    build_stream_rows_for_ppath,
    enrich_data_protection,
    is_initial_copy_rp,
    rpo_display_for_stream,
    stby_streams_status,
    sync_stats_for_stream,
)
from vast_admin_mcp.template_parser import TemplateParser

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DEFAULT_TEMPLATE = os.path.join(REPO_ROOT, "mcp_list_cmds_template.yaml")


def _now() -> datetime:
    return datetime(2026, 11, 23, 12, 0, 0, tzinfo=timezone.utc)


def _iso(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _complete_rp(
    stream: str,
    *,
    point: int,
    age_secs: int,
    duration_secs: int = 60,
    size: int = 1024 * 1024,
    rp_id: int = 1,
) -> dict:
    finish = _now() - timedelta(seconds=age_secs)
    start = finish - timedelta(seconds=duration_secs)
    return {
        "id": rp_id,
        "name": f"{stream} (point {point})",
        "stream_name": stream,
        "state": "COMPLETE",
        "created": _iso(finish),
        "upload_start_time": _iso(start),
        "upload_finish_time": _iso(finish),
        "physical_size": size,
        "logical_size": size,
        "progress_promil": 100,
    }


def _parser() -> TemplateParser:
    with tempfile.TemporaryDirectory() as tmp:
        mods = os.path.join(tmp, "mods.yaml")
        with open(mods, "w") as fh:
            fh.write("---\n")
        return TemplateParser(mods, default_template_path=DEFAULT_TEMPLATE)


class TestDataProtectionTemplate(unittest.TestCase):
    def test_enricher_registered_on_command(self):
        parser = _parser()
        self.assertEqual(parser.get_enricher("data-protection"), "data_protection")
        self.assertIn("data_protection", list_enricher_names())
        self.assertIsNotNone(get_enricher("data_protection"))

    def test_whitelist_includes_restore_points_and_streams(self):
        wl = _parser().api_whitelist
        self.assertEqual(wl.get("replicationrestorepoints"), ["get"])
        self.assertEqual(wl.get("replicationstreams"), ["get"])

    def test_sync_stats_argument_present(self):
        args = {a["name"]: a for a in _parser().get_arguments("data-protection")}
        self.assertIn("sync_stats", args)
        self.assertEqual(args["sync_stats"]["type"], "bool")


class TestMultistreamExpansion(unittest.TestCase):
    def test_single_stream_row(self):
        ppath = {
            "name": "pp1",
            "tenant_name": "default",
            "source_dir": "/data",
            "role": "Source",
            "capabilities": "ASYNC_REPLICATION",
            "state": "Active",
            "health": "OK",
            "enabled": True,
            "protection_policy_name": "pol1",
            "sync_interval": 300,
            "replication_streams": [
                {
                    "name": "s1",
                    "role": "Source",
                    "remote_role": "Destination",
                    "peer_cluster_name": "peer-a",
                    "capabilities": "ASYNC_REPLICATION",
                    "state": "Active",
                    "health": "OK",
                    "enabled": True,
                    "target_exported_dir": "/data",
                    "remote_tenant_name": "default",
                    "protection_policy_name": "pol1",
                }
            ],
        }
        rows = build_stream_rows_for_ppath(
            ppath,
            local_cluster="local",
            remote_targets={},
            latest_by_stream={},
            completed_by_stream={},
            completed_history={},
            include_sync_stats=False,
        )
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["stream"], "s1")
        self.assertEqual(rows[0]["peer_cluster_name"], "peer-a")
        self.assertEqual(rows[0]["streams"], "1")
        self.assertEqual(rows[0]["stby_streams"], "")
        self.assertEqual(rows[0]["rpo"], "-")

    def test_multistream_expands_to_multiple_rows(self):
        ppath = {
            "name": "group1",
            "tenant_name": "t1",
            "source_dir": "/g",
            "role": "Source",
            "capabilities": "ASYNC_REPLICATION",
            "state": "Active",
            "replication_streams": [
                {
                    "name": "to-b",
                    "role": "Source",
                    "remote_role": "Destination",
                    "peer_cluster_name": "peer-b",
                    "capabilities": "ASYNC_REPLICATION",
                    "state": "Active",
                    "target_exported_dir": "/g",
                },
                {
                    "name": "to-c",
                    "role": "Source",
                    "remote_role": "Destination",
                    "peer_cluster_name": "peer-c",
                    "capabilities": "ASYNC_REPLICATION",
                    "state": "Waiting for a standby stream",
                    "target_exported_dir": "/g",
                },
            ],
        }
        rows = build_stream_rows_for_ppath(
            ppath,
            local_cluster="local",
            remote_targets={},
            latest_by_stream={},
            completed_by_stream={},
            completed_history={},
            include_sync_stats=False,
        )
        self.assertEqual(len(rows), 2)
        self.assertEqual({r["stream"] for r in rows}, {"to-b", "to-c"})
        self.assertEqual(rows[0]["streams"], "2")
        self.assertEqual(rows[0]["stby_streams"], "partial")

    def test_local_ppath_without_streams(self):
        ppath = {
            "name": "local-only",
            "tenant_name": "default",
            "source_dir": "/local",
            "role": "Local",
            "state": "Active",
            "replication_streams": [],
        }
        rows = build_stream_rows_for_ppath(
            ppath,
            local_cluster="local",
            remote_targets={},
            latest_by_stream={},
            completed_by_stream={},
            completed_history={},
            include_sync_stats=False,
        )
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["stream"], "-")
        self.assertEqual(rows[0]["stby_streams"], "")


class TestStbyStreams(unittest.TestCase):
    def test_full_partial_none(self):
        base = {
            "name": "g",
            "role": "Source",
            "replication_streams": [
                {
                    "name": "a",
                    "role": "Source",
                    "remote_role": "Destination",
                    "state": "Active",
                },
                {
                    "name": "b",
                    "role": "Source",
                    "remote_role": "Destination",
                    "state": "Active",
                },
            ],
        }
        self.assertEqual(stby_streams_status(base), "full")

        partial = {
            **base,
            "replication_streams": [
                {
                    "name": "a",
                    "role": "Source",
                    "remote_role": "Destination",
                    "state": "Active",
                },
                {
                    "name": "b",
                    "role": "Source",
                    "remote_role": "Destination",
                    "state": "Waiting for a standby stream",
                },
            ],
        }
        self.assertEqual(stby_streams_status(partial), "partial")

        none = {
            **base,
            "replication_streams": [
                {
                    "name": "a",
                    "role": "Source",
                    "remote_role": "Destination",
                    "state": "Waiting for a standby stream",
                },
                {
                    "name": "b",
                    "role": "Source",
                    "remote_role": "Destination",
                    "state": "Waiting for a standby stream",
                },
            ],
        }
        self.assertEqual(stby_streams_status(none), "none")


class TestSyncStatsMath(unittest.TestCase):
    def test_initial_copy_detection(self):
        self.assertTrue(is_initial_copy_rp({"name": "s1 (point 1)"}))
        self.assertTrue(is_initial_copy_rp({"name": "Initial Sync Copy"}))
        self.assertFalse(is_initial_copy_rp({"name": "s1 (point 2)"}))

    def test_sync_stats_excludes_point_one(self):
        history = {
            "s1": [
                _complete_rp("s1", point=3, age_secs=100, duration_secs=40, size=2000, rp_id=3),
                _complete_rp("s1", point=2, age_secs=200, duration_secs=60, size=4000, rp_id=2),
                _complete_rp("s1", point=1, age_secs=300, duration_secs=999, size=999999, rp_id=1),
            ]
        }
        stats = sync_stats_for_stream("s1", history)
        # Averages over point 2+3 only → duration 50s, size 3000B
        self.assertIn("50s", stats)
        self.assertIn("(2)", stats)
        self.assertNotIn("999", stats)

    def test_rpo_sync_in_sync_is_zero(self):
        stream = {
            "name": "sync1",
            "role": "Primary Synchronous Replication",
            "capabilities": "SYNC_REPLICATION",
            "state": "Active",
        }
        ppath = {"role": "Primary Synchronous Replication", "state": "Active"}
        completed = {
            "sync1": _complete_rp("sync1", point=5, age_secs=3600, rp_id=5),
        }
        self.assertEqual(rpo_display_for_stream(stream, ppath, completed), "0")

    def test_rpo_async_uses_age(self):
        from vast_admin_mcp.enrichers.data_protection import (
            format_ago,
            rp_completion_time,
            rpo_for_stream,
        )

        stream = {
            "name": "async1",
            "role": "Source",
            "capabilities": "ASYNC_REPLICATION",
            "state": "Active",
        }
        ppath = {"role": "Source", "state": "Active"}
        completed = {
            "async1": _complete_rp("async1", point=5, age_secs=125, rp_id=5),
        }
        when = rp_completion_time(completed["async1"])
        self.assertIsNotNone(when)
        self.assertEqual(format_ago(when, now=_now()), "2m5s ago")
        with patch(
            "vast_admin_mcp.enrichers.data_protection.format_ago",
            return_value="2m5s ago",
        ):
            self.assertEqual(rpo_for_stream("async1", completed), "2m5s ago")
            self.assertEqual(rpo_display_for_stream(stream, ppath, completed), "2m5s ago")


class TestEnricherSyncStatsFlag(unittest.TestCase):
    def test_sync_stats_false_skips_rp_fetch(self):
        ppath = {
            "name": "pp1",
            "tenant_name": "default",
            "source_dir": "/data",
            "role": "Source",
            "replication_streams": [
                {
                    "name": "s1",
                    "role": "Source",
                    "remote_role": "Destination",
                    "peer_cluster_name": "peer-a",
                    "capabilities": "ASYNC_REPLICATION",
                    "state": "Active",
                    "target_exported_dir": "/data",
                }
            ],
        }
        client = MagicMock()
        with patch(
            "vast_admin_mcp.enrichers.data_protection.fetch_restore_point_indexes"
        ) as fetch_rp, patch(
            "vast_admin_mcp.enrichers.data_protection._fetch_remote_targets",
            return_value={},
        ), patch(
            "vast_admin_mcp.enrichers.data_protection._index_replication_streams"
        ) as index_streams:
            rows = enrich_data_protection(
                [ppath],
                {"sync_stats": False, "cluster": "local"},
                client,
                "local",
                whitelist={"protectedpaths": ["get"]},
            )
            fetch_rp.assert_not_called()
            index_streams.assert_not_called()
            self.assertEqual(len(rows), 1)
            self.assertEqual(rows[0]["rpo"], "-")

    def test_sync_stats_true_fetches_and_fills_rpo(self):
        ppath = {
            "name": "pp1",
            "tenant_name": "default",
            "source_dir": "/data",
            "role": "Source",
            "capabilities": "ASYNC_REPLICATION",
            "state": "Active",
            "sync_interval": 300,
            "replication_streams": [
                {
                    "name": "s1",
                    "role": "Source",
                    "remote_role": "Destination",
                    "peer_cluster_name": "peer-a",
                    "capabilities": "ASYNC_REPLICATION",
                    "state": "Active",
                    "enabled": True,
                    "target_exported_dir": "/data",
                    "remote_tenant_name": "default",
                }
            ],
        }
        completed = {
            "s1": _complete_rp("s1", point=2, age_secs=90, duration_secs=30, rp_id=2)
        }
        history = {
            "s1": [
                _complete_rp("s1", point=2, age_secs=90, duration_secs=30, size=2048, rp_id=2)
            ]
        }
        client = MagicMock()
        with patch(
            "vast_admin_mcp.enrichers.data_protection.fetch_restore_point_indexes",
            return_value=(completed, completed, history, 0),
        ), patch(
            "vast_admin_mcp.enrichers.data_protection._fetch_remote_targets",
            return_value={},
        ), patch(
            "vast_admin_mcp.enrichers.data_protection._index_replication_streams",
            return_value={},
        ), patch(
            "vast_admin_mcp.enrichers.data_protection.format_ago",
            return_value="1m30s ago",
        ):
            rows = enrich_data_protection(
                [ppath],
                {"sync_stats": True, "cluster": "local"},
                client,
                "local",
                whitelist={
                    "protectedpaths": ["get"],
                    "replicationrestorepoints": ["get"],
                    "replicationstreams": ["get"],
                },
            )
            self.assertEqual(len(rows), 1)
            self.assertEqual(rows[0]["rpo"], "1m30s ago")
            self.assertEqual(rows[0]["sync_interval"], "5m")
            self.assertNotEqual(rows[0]["sync_stats"], "-")


if __name__ == "__main__":
    unittest.main()
