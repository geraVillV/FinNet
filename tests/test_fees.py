import unittest
from decimal import Decimal as D

from finnet.fees import FeeSchedule, estimate_fee


class FeeTests(unittest.TestCase):
    def test_known_zero_and_unknown_are_distinct(self):
        self.assertEqual(estimate_fee(FeeSchedule(False), D('2'), D('0.4')), D('0'))
        self.assertIsNone(estimate_fee(FeeSchedule(None), D('2'), D('0.4')))

    def test_documented_curve_and_unsupported_exponent(self):
        self.assertEqual(estimate_fee(FeeSchedule(True, D('0.05'), 1), D('10'), D('0.4')), D('0.120'))
        self.assertIsNone(estimate_fee(FeeSchedule(True, D('0.05'), 2), D('10'), D('0.4')))
