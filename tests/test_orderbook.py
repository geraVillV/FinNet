import unittest
from decimal import Decimal

from finnet.orderbook import BookStatus, MarketBook, InvalidEvent


def snapshot(asset, timestamp="100", bids=None, asks=None):
    return {"event_type": "book", "market": "market", "asset_id": asset,
            "timestamp": timestamp, "hash": "snapshot", "bids": bids or [], "asks": asks or []}


def change(asset, side, price, size):
    return {"asset_id": asset, "side": side, "price": price, "size": size, "hash": "order"}


def delta(changes, timestamp="100", market="market"):
    return {"event_type": "price_change", "market": market, "timestamp": timestamp, "price_changes": changes}


class OrderBookTests(unittest.TestCase):
    def setUp(self):
        self.market = MarketBook("market", "yes", "no")
        self.market.begin_connection()

    def ready(self):
        self.market.process(snapshot("yes"), 10)
        self.market.process(snapshot("no"), 11)

    def test_empty_snapshots_and_readiness(self):
        self.market.process(snapshot("yes"), 10)
        self.assertEqual(self.market.status, BookStatus.WAITING_SNAPSHOT)
        self.market.process(snapshot("no"), 11)
        self.assertEqual(self.market.status, BookStatus.READY)
        self.assertEqual(self.market.books["yes"].asks, {})
        self.assertEqual(self.market.books["yes"].source_timestamp, 100)
        self.assertEqual(self.market.books["yes"].received_at, 10)
        self.assertEqual(self.market.books["yes"].book_hash, "snapshot")

    def test_updates_multiple_assets_and_equal_timestamps(self):
        self.ready()
        self.market.process(delta([change("yes", "SELL", "0.4", "5"), change("no", "BUY", "0.6", "2")]), 12)
        self.market.process(delta([change("yes", "SELL", "0.4", "3")]), 13)
        self.assertEqual(self.market.books["yes"].asks[Decimal("0.4")], Decimal("3"))
        self.assertEqual(self.market.books["no"].bids[Decimal("0.6")], Decimal("2"))
        self.market.process(delta([change("yes", "SELL", "0.4", "0")]), 14)
        self.assertEqual(self.market.books["yes"].asks, {})

    def test_old_event_desynchronizes_both(self):
        self.ready()
        with self.assertRaises(InvalidEvent):
            self.market.process(delta([change("yes", "BUY", "0.2", "3")], "99"), 15)
        self.assertEqual(self.market.status, BookStatus.DESYNCED)

    def test_bad_identity_and_levels_are_atomic(self):
        self.ready()
        with self.assertRaises(InvalidEvent):
            self.market.process(delta([change("yes", "SELL", "0.2", "3"), change("bad", "BUY", "0.4", "2")]), 12)
        self.assertEqual(self.market.status, BookStatus.DESYNCED)
        self.assertEqual(self.market.books["yes"].asks, {})

    def test_delta_before_snapshot_is_not_replayed(self):
        self.market.process(delta([change("yes", "SELL", "0.2", "3")], "99"), 9)
        self.ready()
        self.assertEqual(self.market.books["yes"].asks, {})

    def test_reconnection_requires_new_snapshots(self):
        self.ready()
        self.market.disconnect()
        self.assertEqual(self.market.status, BookStatus.DESYNCED)
        self.market.begin_connection()
        self.market.process(snapshot("yes"), 20)
        self.assertEqual(self.market.status, BookStatus.WAITING_SNAPSHOT)
        self.market.process(snapshot("no"), 21)
        self.assertEqual(self.market.status, BookStatus.READY)

    def test_invalid_snapshot_fails(self):
        bad = snapshot("yes", bids=[{"price": "NaN", "size": "2"}])
        with self.assertRaises(InvalidEvent):
            self.market.process(bad, 10)
        self.assertEqual(self.market.status, BookStatus.DESYNCED)

    def test_snapshot_replaces_unsorted_levels(self):
        levels = [{"price": "0.8", "size": "2"}, {"price": "0.3", "size": "4"}]
        self.market.process(snapshot("yes", asks=levels), 10)
        self.market.process(snapshot("yes", timestamp="101", asks=[{"price": "0.5", "size": "6"}]), 11)
        self.assertEqual(self.market.books["yes"].asks, {Decimal("0.5"): Decimal("6")})

    def test_wrong_market_is_rejected(self):
        with self.assertRaises(InvalidEvent):
            self.market.process(delta([change("yes", "BUY", "0.5", "1")], market="other"), 10)
        self.assertEqual(self.market.status, BookStatus.DESYNCED)
