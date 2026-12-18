import ast
import logging
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock

ROOT = Path(__file__).resolve().parents[1]


def load_function(relative_path, name, namespace):
    # Load the real function without initializing production clients at import.
    source = ast.parse((ROOT / relative_path).read_text())
    fn = next(n for n in source.body if isinstance(n, ast.FunctionDef) and n.name == name)
    module = ast.Module(body=[fn], type_ignores=[])
    exec(compile(module, relative_path, "exec"), namespace)
    return namespace[name]


class ListingImportRegression(unittest.TestCase):
    def test_brightdata_is_used_when_primary_fetch_fails(self):
        node = {
            "id": "fallback-listing",
            "areaName": "Chelsea",
            "bedroomCount": 1,
            "fullBathroomCount": 1,
            "halfBathroomCount": 0,
            "price": 4000,
        }
        fetch = Mock(side_effect=[RuntimeError("primary unavailable"), {"edges": [{"node": node}]}])
        redis = Mock()
        redis.get.return_value = None
        stats = {
            "not_linked_to_building": 0,
            "linked_to_existing_building": 0,
            "linked_to_new_building": 0,
        }
        func = load_function("util/insert_listings.py", "_insert_listings_util", {
            "fetch_listings": fetch,
            "redis": redis,
            "logger": Mock(),
            "_log_event": Mock(),
            "normalize_streeteasy_area_name": lambda area, zip_code: area,
            "matches_ernie_search": Mock(return_value=False),
            "find_matching_customers": Mock(return_value=[]),
            "send_push_notification": Mock(),
            "fetch_listing_statuses": Mock(return_value=None),
            "upsert_new_listings": Mock(),
        })

        result = func(2, "test", stats)

        self.assertEqual(result["newListings"][0]["id"], "fallback-listing")
        self.assertEqual(stats["source"], "brightdata")
        self.assertEqual(fetch.call_args_list[0].kwargs, {"method": "v6", "per_page": 2})
        self.assertEqual(fetch.call_args_list[1].kwargs, {"method": "brightdata", "per_page": 2})

    def test_missing_media_does_not_prevent_saving_batch(self):
        base = {"areaName": "Chelsea", "fullBathroomCount": 1, "halfBathroomCount": 0}
        nodes = [
            dict(base, id="no-photo", leadMedia={"photo": None}, photos=None, geoPoint=None),
            dict(base, id="with-photo", leadMedia={"photo": {"key": "hero"}},
                 photos=[None, {"key": None}, {"key": "one"}, {}, {"key": "two"}],
                 geoPoint={"latitude": 40, "longitude": -74}),
        ]
        save = Mock()
        redis = Mock()
        redis.get.return_value = None
        customer_push = Mock()
        func = load_function("util/insert_listings.py", "_insert_listings_util", {
            "fetch_listings": Mock(return_value={"edges": [{"node": n} for n in nodes]}),
            "redis": redis, "logger": Mock(), "_log_event": Mock(),
            "normalize_streeteasy_area_name": lambda area, zip_code: area,
            "matches_ernie_search": Mock(return_value=False),
            "find_matching_customers": Mock(return_value=[]),
            "send_push_notification": customer_push,
            "fetch_listing_statuses": Mock(return_value=None),
            "upsert_new_listings": save,
        })
        result = func(10, "test", {
            "not_linked_to_building": 0, "linked_to_existing_building": 0,
            "linked_to_new_building": 0,
        })["newListings"]
        save.assert_called_once_with(result)
        redis.set.assert_called_once_with("last_ids", "no-photo,with-photo")
        customer_push.assert_not_called()
        self.assertEqual(len(result), 2)
        self.assertIsNone(result[0]["lead_media_photo"])
        self.assertIsNone(result[0]["latitude"])
        self.assertEqual(result[0]["photos"], "")
        self.assertEqual(result[1]["lead_media_photo"], "hero")
        self.assertEqual(result[1]["photos"], "one,two")
        self.assertEqual(result[1]["longitude"], -74)

    def test_upstream_logging_omits_credentials_and_keeps_status(self):
        logger = logging.getLogger("listing-test")
        namespace = {"logger": logger, "re": __import__("re"), "json": __import__("json")}
        namespace["_forbidden_response_metadata"] = load_function(
            "util/get_listings.py", "_forbidden_response_metadata", namespace
        )
        func = load_function("util/get_listings.py", "_log_fetch_failure", namespace)
        error = ValueError("https://example.test?api_key=never-log-this")
        error.response = SimpleNamespace(status_code=403, headers={})
        with self.assertLogs(logger, level="WARNING") as captured:
            func("v6", error, 1)
        self.assertIn("upstream_status=403", captured.output[0])
        self.assertIn("ValueError", captured.output[0])
        self.assertNotIn("never-log-this", captured.output[0])
