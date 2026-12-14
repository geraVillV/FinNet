import unittest

from experiments.orderbook_integration_check import validate_result


class IntegrationResultTests(unittest.TestCase):
    def report(self):
        return {"transitions": ["WAITING_SNAPSHOT", "READY", "DESYNCED", "WAITING_SNAPSHOT", "READY", "DESYNCED"],
                "snapshots": [{"yes", "no"}, {"yes", "no"}], "errors": [],
                "intentional_close": True, "ready_before_shutdown": True}

    def test_success_without_price_changes(self):
        self.assertEqual(validate_result(self.report()), [])

    def test_missing_snapshot_is_failure(self):
        report = self.report()
        report["snapshots"][1] = {"yes"}
        self.assertTrue(validate_result(report))

    def test_unexpected_disconnect_is_failure(self):
        report = self.report()
        report["errors"].append("unexpected close")
        self.assertTrue(validate_result(report))


if __name__ == "__main__":
    unittest.main()
