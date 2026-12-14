import asyncio
import json
import unittest

from finnet.market_stream import MarketStream
from finnet.orderbook import BookStatus, MarketBook
from test_orderbook import snapshot


class Socket:
    def __init__(self, messages, market):
        self.messages = iter(messages)
        self.market = market
        self.sent = []
        self.seen = []

    async def __aenter__(self):
        return self

    async def __aexit__(self, *args):
        return False

    async def send(self, message):
        self.sent.append(message)

    async def recv(self):
        self.seen.append(self.market.status)
        try:
            item = next(self.messages)
        except StopIteration:
            raise OSError("conexión cerrada")
        if isinstance(item, Exception):
            raise item
        return json.dumps(item)


class MarketStreamTests(unittest.IsolatedAsyncioTestCase):
    async def test_disconnect_notifies_after_invalidation(self):
        market = MarketBook('market', 'yes', 'no')
        socket = Socket([], market)
        calls = []
        stream = MarketStream(market, connector=lambda *a, **k: socket, max_attempts=1,
                              on_disconnect=lambda book: calls.append((book.condition_id, book.status)))
        await stream.run()
        self.assertEqual(calls, [('market', BookStatus.DESYNCED)])

    async def test_reconnect_gets_fresh_snapshots_and_invalidates(self):
        market = MarketBook("market", "yes", "no")
        first = Socket([snapshot("yes"), snapshot("no")], market)
        second = Socket([snapshot("yes"), snapshot("no")], market)
        sockets = iter([first, second])
        stream = MarketStream(market, connector=lambda *a, **k: next(sockets), max_attempts=2, retry_delay=0)
        await stream.run()
        self.assertEqual(first.seen, [BookStatus.WAITING_SNAPSHOT, BookStatus.WAITING_SNAPSHOT, BookStatus.READY])
        self.assertEqual(second.seen, first.seen)
        self.assertEqual(market.status, BookStatus.DESYNCED)
        self.assertEqual(json.loads(first.sent[0]), {"type": "market", "assets_ids": ["yes", "no"]})
        self.assertEqual(len(stream.errors), 2)

    async def test_invalid_message_invalidates_connection(self):
        market = MarketBook("market", "yes", "no")
        socket = Socket([snapshot("bad")], market)
        stream = MarketStream(market, connector=lambda *a, **k: socket, max_attempts=1, retry_delay=0)
        await stream.run()
        self.assertEqual(market.status, BookStatus.DESYNCED)
        self.assertEqual(len(stream.errors), 1)

    async def test_connect_error_retries_are_bounded(self):
        market = MarketBook("market", "yes", "no")
        calls = []

        def connector(*args, **kwargs):
            calls.append(1)
            raise OSError("red no disponible")

        stream = MarketStream(market, connector=connector, max_attempts=2, retry_delay=0)
        await stream.run()
        self.assertEqual(len(calls), 2)
        self.assertEqual(len(stream.errors), 2)
        self.assertEqual(market.status, BookStatus.DESYNCED)

    async def test_missing_snapshot_times_out(self):
        market = MarketBook("market", "yes", "no")

        class SilentSocket(Socket):
            async def recv(self):
                await asyncio.sleep(1)

        socket = SilentSocket([], market)
        stream = MarketStream(market, connector=lambda *a, **k: socket, max_attempts=1, snapshot_timeout=0.01)
        await stream.run()
        self.assertEqual(market.status, BookStatus.DESYNCED)
        self.assertTrue(stream.errors)

    async def test_heartbeat_ping_and_pong(self):
        market = MarketBook("market", "yes", "no")

        class HeartbeatSocket(Socket):
            async def recv(self):
                await asyncio.sleep(0.02)
                return "PONG"

        socket = HeartbeatSocket([], market)
        stream = MarketStream(market, connector=lambda *a, **k: socket, max_attempts=1, heartbeat_interval=0.01, pong_timeout=0.05)
        task = asyncio.create_task(stream.run())
        await asyncio.sleep(0.035)
        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task
        self.assertIn("PING", socket.sent)
        self.assertEqual(market.status, BookStatus.DESYNCED)
