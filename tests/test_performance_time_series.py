"""Tests for compact time-series extraction and format='json' in list_performance_graph."""

import unittest
from unittest.mock import MagicMock, patch

from vast_admin_mcp.functions import (
    _downsample_points,
    _extract_performance_time_series,
    _format_series_timestamp,
    list_performance_graph,
)


class TestTimeSeriesExtraction(unittest.TestCase):
    def test_timestamp_normalization(self):
        self.assertEqual(_format_series_timestamp(1700000000), "2023-11-14T22:13:20Z")
        self.assertEqual(_format_series_timestamp(1700000000000), "2023-11-14T22:13:20Z")
        self.assertEqual(_format_series_timestamp("2026-12-02T10:00:00+00:00"), "2026-12-02T10:00:00Z")

    def test_downsample_preserves_first_and_last(self):
        pts = [{"ts": f"t{i}", "value": float(i)} for i in range(100)]
        sampled = _downsample_points(pts, 10)
        self.assertEqual(len(sampled), 10)
        self.assertEqual(sampled[0], pts[0])
        self.assertEqual(sampled[-1], pts[-1])

    def test_extract_series_skips_nans_and_supports_multi_instance(self):
        prop_list = ["timestamp", "object_id", "Capacity,logical_space_in_use"]
        monitor_props = ["Capacity,logical_space_in_use"]
        data_points = [
            [1700000000, 1, 100.0],
            [1700003600, 1, float("nan")],
            [1700007200, 1, 140.0],
            [1700000000, 2, 200.0],
            [1700007200, 2, 260.0],
        ]
        instance_data = {1: "tenant-a", 2: "tenant-b"}

        res = _extract_performance_time_series(
            data_points=data_points,
            prop_list_response=prop_list,
            monitor_prop_list=monitor_props,
            instance_data=instance_data,
            max_points=30,
        )
        self.assertEqual(res["max_points"], 30)
        summary_metrics = res["summary"]["metrics"]
        self.assertEqual(len(summary_metrics), 1)
        pts = summary_metrics[0]["points"]
        self.assertEqual(len(pts), 2)
        self.assertEqual(pts[0]["ts"], "2023-11-14T22:13:20Z")
        self.assertAlmostEqual(pts[0]["value"], 150.0)
        self.assertAlmostEqual(pts[1]["value"], 200.0)

        self.assertIn("instances", res)
        by_name = {i["instance_name"]: i["metrics"][0]["points"] for i in res["instances"]}
        self.assertEqual(len(by_name["tenant-a"]), 2)
        self.assertAlmostEqual(by_name["tenant-a"][0]["value"], 100.0)
        self.assertAlmostEqual(by_name["tenant-b"][1]["value"], 260.0)


class TestListPerformanceGraphJsonFormat(unittest.TestCase):
    @patch("vast_admin_mcp.functions._create_performance_graph")
    @patch("vast_admin_mcp.functions.call_vast_api")
    @patch("vast_admin_mcp.functions.get_api_whitelist", return_value={})
    @patch("vast_admin_mcp.functions._get_all_instances", return_value=[{"id": 7, "name": "dataengine-sandbox"}])
    @patch("vast_admin_mcp.functions._get_instance_ids", return_value=[7])
    @patch("vast_admin_mcp.functions._get_monitor_by_name")
    @patch("vast_admin_mcp.functions.create_vast_client", return_value=MagicMock())
    @patch("vast_admin_mcp.functions.resolve_cluster_identifier", return_value=("10.0.0.1", {"tenant": "default"}, "var201"))
    @patch("vast_admin_mcp.functions.load_config", return_value={})
    def test_format_json_skips_png_and_returns_series(
        self,
        _mock_cfg,
        _mock_resolve,
        _mock_client,
        mock_monitor,
        _mock_ids,
        _mock_all,
        _mock_wl,
        mock_api,
        mock_create_graph,
    ):
        mock_monitor.return_value = {
            "id": 42,
            "name": "Tenants Capacity",
            "object_type": "tenant",
            "prop_list": ["Capacity,logical_space_in_use"],
            "time_frame": "14d",
        }
        mock_api.return_value = {
            "prop_list": ["timestamp", "object_id", "Capacity,logical_space_in_use"],
            "object_ids": [7],
            "data": [
                [1700000000 + i * 3600, 7, 1000.0 + i * 10.0] for i in range(50)
            ],
        }

        res = list_performance_graph(
            monitor_name="Tenants Capacity",
            cluster="var201",
            timeframe="14d",
            instances="dataengine-sandbox",
            format="json",
            max_points=12,
        )

        mock_create_graph.assert_not_called()
        self.assertNotIn("resource_uri", res)
        self.assertNotIn("file_path", res)
        self.assertEqual(res["monitor_name"], "Tenants Capacity")
        self.assertEqual(res["instances"], ["dataengine-sandbox"])
        self.assertIn("statistics", res)
        self.assertIn("series", res)
        m = res["series"]["summary"]["metrics"][0]
        self.assertEqual(m["total_points"], 50)
        self.assertEqual(len(m["points"]), 12)
        self.assertAlmostEqual(m["points"][0]["value"], 1000.0)
        self.assertAlmostEqual(m["points"][-1]["value"], 1490.0)

    def test_invalid_format_raises(self):
        with self.assertRaises(ValueError):
            list_performance_graph("Tenants Capacity", "var201", format="svg")


if __name__ == "__main__":
    unittest.main()
