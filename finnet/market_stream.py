"""Suscripción pública y recuperación conservadora de un mercado."""
import asyncio
import json
import time

import websockets

from finnet.orderbook import BookStatus, InvalidEvent


MARKET_URL = "wss://ws-subscriptions-clob.polymarket.com/ws/market"


class MarketStream:
    def __init__(self, market, *, connector=websockets.connect, max_attempts=3,
                 retry_delay=1.0, heartbeat_interval=10.0, pong_timeout=10.0, snapshot_timeout=15.0,
                 on_disconnect=None):
        if max_attempts < 1 or retry_delay < 0 or heartbeat_interval <= 0 or pong_timeout <= 0 or snapshot_timeout <= 0:
            raise ValueError("parámetros de reconexión inválidos")
        self.market = market
        self.connector = connector
        self.max_attempts = max_attempts
        self.retry_delay = retry_delay
        self.heartbeat_interval = heartbeat_interval
        self.pong_timeout = pong_timeout
        self.snapshot_timeout = snapshot_timeout
        self.errors = []
        self.on_disconnect = on_disconnect

    async def _heartbeat(self, socket, pong):
        while True:
            await asyncio.sleep(self.heartbeat_interval)
            pong.clear()
            await socket.send("PING")
            await asyncio.wait_for(pong.wait(), self.pong_timeout)

    async def _receive(self, socket, pong, ready):
        while True:
            raw = await socket.recv()
            received_at = time.time()
            if raw == "PONG":
                pong.set()
                continue
            try:
                payload = json.loads(raw)
            except (TypeError, ValueError) as exc:
                raise InvalidEvent("mensaje WebSocket inválido") from exc
            events = payload if isinstance(payload, list) else [payload]
            if not events:
                raise InvalidEvent("lote vacío")
            for event in events:
                if not isinstance(event, dict) or not isinstance(event.get("event_type"), str):
                    raise InvalidEvent("evento WebSocket inválido")
                if event["event_type"] in ("book", "price_change"):
                    self.market.process(event, received_at)
                    if self.market.status == BookStatus.READY:
                        ready.set()

    async def _wait_for_snapshots(self, ready):
        await asyncio.wait_for(ready.wait(), self.snapshot_timeout)
        await asyncio.Future()

    async def _session(self, socket):
        await socket.send(json.dumps({"type": "market", "assets_ids": [self.market.yes_token, self.market.no_token]}))
        pong, ready = asyncio.Event(), asyncio.Event()
        tasks = [asyncio.create_task(self._receive(socket, pong, ready)), asyncio.create_task(self._heartbeat(socket, pong)),
                 asyncio.create_task(self._wait_for_snapshots(ready))]
        try:
            done, _ = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
            for task in done:
                task.result()
        finally:
            for task in tasks:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)

    async def run(self):
        """Intentos totales acotados; una desconexión siempre invalida el estado."""
        for attempt in range(self.max_attempts):
            self.market.begin_connection()
            disconnected = False
            try:
                async with self.connector(MARKET_URL, open_timeout=15, close_timeout=3, ping_interval=None) as socket:
                    await self._session(socket)
            except (OSError, TimeoutError, InvalidEvent, websockets.exceptions.WebSocketException) as exc:
                self.errors.append(f"{type(exc).__name__}: {exc}")
                disconnected = True
            finally:
                self.market.disconnect()
                if disconnected and self.on_disconnect is not None:
                    self.on_disconnect(self.market)
            if attempt + 1 < self.max_attempts:
                await asyncio.sleep(self.retry_delay * (2 ** attempt))
