"""Prueba real y acotada del tracker, sin órdenes ni almacenamiento de datos crudos."""
import argparse
import asyncio
from collections import Counter
from datetime import datetime, timezone
from decimal import Decimal
import json
from urllib.parse import urlencode

import websockets

from experiments.polymarket_probe import GAMMA, get_json, market_pair
from finnet.market_stream import MarketStream
from finnet.orderbook import BookStatus, MarketBook


def validate_result(report):
    failures = list(report["errors"])
    expected = ["WAITING_SNAPSHOT", "READY", "DESYNCED", "WAITING_SNAPSHOT", "READY", "DESYNCED"]
    if report["transitions"] != expected:
        failures.append("Transiciones de estado inesperadas")
    if report["snapshots"] != [{"yes", "no"}, {"yes", "no"}]:
        failures.append("Faltan snapshots de ambos tokens en alguna conexión")
    if not report["intentional_close"] or not report["ready_before_shutdown"]:
        failures.append("No se completó el cierre controlado y la recuperación")
    return failures


class AuditedBook(MarketBook):
    def __init__(self, pair):
        super().__init__(pair["condition_id"], pair["assets"]["yes"], pair["assets"]["no"])
        self.labels = {value: key for key, value in pair["assets"].items()}
        self.transitions = []
        self.snapshots = []
        self.counts = Counter()

    def begin_connection(self):
        super().begin_connection()
        self.snapshots.append(set())
        self.transitions.append(self.status.value)

    def disconnect(self):
        before = self.status
        super().disconnect()
        if before != self.status:
            self.transitions.append(self.status.value)

    def process(self, event, received_at):
        before = self.status
        super().process(event, received_at)
        if self.status != before:
            self.transitions.append(self.status.value)
        self.counts[event["event_type"]] += 1
        if event["event_type"] == "book":
            book = self.books[event["asset_id"]]
            for side in ("bids", "asks"):
                expected = {Decimal(level["price"]): Decimal(level["size"]) for level in event[side]}
                if getattr(book, side) != expected:
                    raise AssertionError("Snapshot distinto del libro aplicado")
            self.snapshots[-1].add(self.labels[event["asset_id"]])
            affected = [book]
        else:
            latest = {}
            for item in event["price_changes"]:
                latest[(item["asset_id"], item["side"], Decimal(item["price"]))] = Decimal(item["size"])
            affected = []
            for (asset, side, price), size in latest.items():
                book = self.books[asset]
                if not book.has_snapshot:
                    continue
                levels = book.bids if side == "BUY" else book.asks
                if levels.get(price, Decimal(0)) != size:
                    raise AssertionError("Nivel aplicado distinto de la actualización")
                affected.append(book)
            self.counts["level_changes"] += len(event["price_changes"])
        for book in affected:
            if book.source_timestamp != int(event["timestamp"]) or book.received_at != received_at:
                raise AssertionError("Timestamp de origen o recepción incorrecto")


class CaptureConnection:
    def __init__(self):
        self.sockets = []

    def __call__(self, *args, **kwargs):
        owner = self

        class Context:
            def __init__(self):
                self.connection = websockets.connect(*args, **kwargs)

            async def __aenter__(self):
                socket = await self.connection.__aenter__()
                owner.sockets.append(socket)
                return socket

            async def __aexit__(self, *exc):
                return await self.connection.__aexit__(*exc)

        return Context()


async def wait_ready(book, task, count):
    async def wait():
        while book.transitions.count("READY") < count:
            if task.done():
                raise RuntimeError("El cliente terminó antes de READY")
            await asyncio.sleep(0.05)
        if book.status != BookStatus.READY:
            raise RuntimeError("El mercado no está READY")
    await asyncio.wait_for(wait(), timeout=30)


async def observe_window(task, seconds):
    done, _ = await asyncio.wait([task], timeout=seconds)
    if done:
        task.result()
        raise RuntimeError("El cliente terminó durante la observación")


async def run(seconds):
    report = {"started_at_utc": datetime.now(timezone.utc).isoformat(), "errors": [],
              "transitions": [], "snapshots": [], "intentional_close": False, "ready_before_shutdown": False}
    book = stream = task = None
    try:
        page, _ = await asyncio.to_thread(get_json, GAMMA + "?" + urlencode({"closed": "false", "limit": 100}))
        if not isinstance(page, list):
            raise ValueError("Gamma no devolvió una lista")
        pair = next((pair for item in page if isinstance(item, dict) and (pair := market_pair(item))), None)
        if pair is None:
            raise ValueError("No se encontró un mercado binario válido")
        report["market"] = pair
        book = AuditedBook(pair)
        connector = CaptureConnection()
        stream = MarketStream(book, connector=connector, max_attempts=2, retry_delay=1)
        task = asyncio.create_task(stream.run())
        await wait_ready(book, task, 1)
        await observe_window(task, seconds)
        if len(connector.sockets) != 1 or stream.errors:
            raise RuntimeError("Desconexión inesperada antes del cierre controlado")
        report["intentional_close"] = True
        await asyncio.wait_for(connector.sockets[0].close(), timeout=10)
        await wait_ready(book, task, 2)
        await observe_window(task, seconds)
        report["ready_before_shutdown"] = book.status == BookStatus.READY
    except Exception as exc:
        report["errors"].append(f"{type(exc).__name__}: {exc}")
    finally:
        if task is not None:
            task.cancel()
            result = await asyncio.gather(task, return_exceptions=True)
            if result and isinstance(result[0], BaseException) and not isinstance(result[0], asyncio.CancelledError):
                report["errors"].append(f"{type(result[0]).__name__}: {result[0]}")
        if stream is not None:
            errors = list(stream.errors)
            if report["intentional_close"] and errors and errors[0].startswith("ConnectionClosedOK:"):
                report["controlled_close"] = errors.pop(0)
            else:
                report["errors"].append("No se confirmó el cierre WebSocket intencional")
            report["errors"].extend(errors)
        if book is not None:
            report["transitions"] = book.transitions
            report["snapshots"] = book.snapshots
            report["event_counts"] = dict(book.counts)
        report["finished_at_utc"] = datetime.now(timezone.utc).isoformat()
    failures = validate_result(report)
    report["summary"] = {"status": "failed" if failures else "success", "failures": failures}
    report["snapshots"] = [sorted(items) for items in report["snapshots"]]
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--seconds", type=int, default=15, choices=range(1, 61))
    args = parser.parse_args()
    report = asyncio.run(run(args.seconds))
    print(json.dumps(report, ensure_ascii=False, indent=2))
    return 0 if report["summary"]["status"] == "success" else 1


if __name__ == "__main__":
    raise SystemExit(main())
