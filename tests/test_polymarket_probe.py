import unittest
import io
import json
import sys
from contextlib import redirect_stdout
from decimal import Decimal
from unittest.mock import patch
from urllib.error import URLError
from experiments import polymarket_probe as probe
from experiments.polymarket_probe import market_pair, best_ask, summarize_book


class ProbeTests(unittest.TestCase):
    def market(self):
        return {"id": "1", "conditionId": "0xabc", "version": "v1", "active": True,
                "closed": False, "acceptingOrders": True, "enableOrderBook": True,
                "outcomes": '["No", "Yes"]', "clobTokenIds": '["2", "1"]',
                "positionIds": ["3", "4"]}

    def test_version_and_labels_choose_correct_assets(self):
        m = self.market()
        self.assertEqual(market_pair(m)["assets"], {"no": "2", "yes": "1"})
        m["version"] = "v2"
        self.assertEqual(market_pair(m)["assets"], {"no": "3", "yes": "4"})
        m["version"] = "unknown"
        self.assertIsNone(market_pair(m))

    def test_duplicate_ids_and_non_open_rejected(self):
        m = self.market()
        m["clobTokenIds"] = '["1", "1"]'
        self.assertIsNone(market_pair(m))
        m = self.market()
        m["acceptingOrders"] = False
        self.assertIsNone(market_pair(m))

    def test_lowest_ask_decimal_and_empty(self):
        levels = [{"price": "0.9", "size": "3"}, {"price": "0.10", "size": "2.5"}]
        self.assertEqual(best_ask(levels), (Decimal("0.10"), Decimal("2.5")))
        self.assertIsNone(best_ask([]))
        with self.assertRaises(ValueError):
            best_ask([{"price": "NaN", "size": "1"}])

    def test_book_identity_checked(self):
        with self.assertRaises(ValueError):
            summarize_book({"market": "wrong", "asset_id": "1", "asks": []}, "0xabc", "1")

    def run_main(self, fail_book=False, missing_snapshot=False, gamma_error=False, ws_error=False):
        markets = []
        for i in range(5):
            market = self.market() | {"id": str(i), "conditionId": f"condition{i}",
                                    "clobTokenIds": json.dumps([f"no{i}", f"yes{i}"])}
            markets.append(market)

        def get(url):
            if url.startswith(probe.GAMMA):
                if gamma_error:
                    raise URLError("offline")
                return markets, {"received_at_utc": "time"}
            asset = url.split("token_id=")[1]
            if fail_book and asset == "no1":
                raise URLError("offline")
            return {"market": f"condition{asset[-1]}", "asset_id": asset, "asks": []}, {"received_at_utc": "time"}

        async def observe(pair, seconds):
            snapshots = [{"asset_id": "no0"}, {"asset_id": "yes0"}]
            return {"attempts": [{"errors": ["desconexión"] if ws_error else [], "snapshots": snapshots, "counts": {}},
                                 {"errors": [], "snapshots": snapshots[:1] if missing_snapshot else snapshots, "counts": {}}]}

        output = io.StringIO()
        with patch.object(sys, "argv", ["probe"]), patch.object(probe, "get_json", side_effect=get), patch.object(probe, "observe", observe), redirect_stdout(output):
            code = probe.main()
        return code, json.loads(output.getvalue())

    def test_exit_success_without_updates_or_asks(self):
        code, report = self.run_main()
        self.assertEqual(code, 0)
        self.assertEqual(report["summary"]["status"], "success")

    def test_exit_failure_for_partial_rest_error(self):
        code, report = self.run_main(fail_book=True)
        self.assertNotEqual(code, 0)
        self.assertIn("error", report["markets"][1]["books"]["no"])
        self.assertEqual(report["summary"]["status"], "failed")

    def test_exit_failure_for_missing_snapshot(self):
        code, report = self.run_main(missing_snapshot=True)
        self.assertNotEqual(code, 0)
        self.assertTrue(report["summary"]["failures"])

    def test_exit_failure_for_gamma_error(self):
        code, report = self.run_main(gamma_error=True)
        self.assertNotEqual(code, 0)
        self.assertTrue(report["errors"])

    def test_exit_failure_for_websocket_error_despite_snapshots(self):
        code, report = self.run_main(ws_error=True)
        self.assertEqual(code, 1)
        self.assertTrue(any("desconexión" in item for item in report["summary"]["failures"]))


if __name__ == "__main__":
    unittest.main()
