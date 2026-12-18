import ast
import json
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock


ROOT = Path(__file__).resolve().parents[1]


def load_function(name, namespace):
    source = ast.parse((ROOT / "util/get_listings.py").read_text())
    fn = next(node for node in source.body if isinstance(node, ast.FunctionDef) and node.name == name)
    module = ast.Module(body=[fn], type_ignores=[])
    exec(compile(module, "util/get_listings.py", "exec"), namespace)
    return namespace[name]


class FakeHTTPException(Exception):
    def __init__(self, status_code, detail):
        self.status_code = status_code
        self.detail = detail
        super().__init__(detail)


class BrightDataListingFetchTests(unittest.TestCase):
    def test_posts_graphql_request_through_unlocker(self):
        response = Mock()
        response.json.return_value = {"data": {"searchRentals": {"edges": [{"node": {"id": "1"}}]}}}
        post = Mock(return_value=response)
        requests = SimpleNamespace(
            post=post,
            exceptions=SimpleNamespace(RequestException=Exception),
        )
        namespace = {
            "BRIGHTDATA_API_KEY": "test-key",
            "BRIGHTDATA_ZONE": "firstmover_1",
            "BRIGHTDATA_API_URL": "https://ub.api.brightdata.com/request",
            "SE_API_URL": "https://api-v6.streeteasy.com/",
            "HTTPException": FakeHTTPException,
            "json": json,
            "requests": requests,
            "_listing_payload": lambda per_page: {"variables": {"perPage": per_page}},
            "_streeteasy_headers": lambda: {"content-type": "application/json"},
            "_search_rentals": lambda result: result.json()["data"]["searchRentals"],
            "_log_fetch_failure": Mock(),
        }
        fetch = load_function("fetch_listings_brightdata", namespace)

        result = fetch(3)

        self.assertEqual(result["edges"][0]["node"]["id"], "1")
        request = post.call_args.kwargs
        self.assertEqual(request["timeout"], 90)
        self.assertEqual(request["headers"]["Authorization"], "Bearer test-key")
        self.assertEqual(request["json"]["zone"], "firstmover_1")
        self.assertEqual(request["json"]["method"], "POST")
        self.assertEqual(request["json"]["headers"]["content-type"], "application/json")
        self.assertEqual(json.loads(request["json"]["body"])["variables"]["perPage"], 3)

    def test_missing_api_key_fails_before_request(self):
        post = Mock()
        namespace = {
            "BRIGHTDATA_API_KEY": None,
            "HTTPException": FakeHTTPException,
            "requests": SimpleNamespace(
                post=post,
                exceptions=SimpleNamespace(RequestException=Exception),
            ),
        }
        fetch = load_function("fetch_listings_brightdata", namespace)

        with self.assertRaises(FakeHTTPException) as captured:
            fetch(3)

        self.assertEqual(captured.exception.status_code, 500)
        post.assert_not_called()


if __name__ == "__main__":
    unittest.main()
