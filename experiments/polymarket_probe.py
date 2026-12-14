#!/usr/bin/env python3
"""Sonda observacional y temporal de datos públicos de Polymarket."""
import argparse
import asyncio
from collections import Counter
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation
import json
import sys
import time
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

GAMMA = "https://gamma-api.polymarket.com/markets"
BOOK = "https://clob.polymarket.com/book"
WS = "wss://ws-subscriptions-clob.polymarket.com/ws/market"


def now():
    return datetime.now(timezone.utc).isoformat()


def market_pair(m):
    if not (m.get("active") is True and m.get("closed") is False and
            m.get("acceptingOrders") is True and m.get("enableOrderBook") is True and m.get("conditionId")):
        return None
    try:
        labels = json.loads(m["outcomes"]) if isinstance(m["outcomes"], str) else m["outcomes"]
        version = m.get("version")
        ids = m.get("clobTokenIds") if version == "v1" else m.get("positionIds") if version == "v2" else None
        ids = json.loads(ids) if isinstance(ids, str) else ids
        labels = [x.lower() for x in labels]
        if len(labels) != 2 or set(labels) != {"yes", "no"} or len(ids) != 2 or any(not isinstance(x, str) or not x for x in ids) or ids[0] == ids[1]:
            return None
        return {"id": m.get("id"), "question": m.get("question"), "condition_id": m["conditionId"],
                "version": version, "assets": dict(zip(labels, ids))}
    except (KeyError, TypeError, ValueError, AttributeError):
        return None


def best_ask(levels):
    if not isinstance(levels, list):
        raise ValueError("asks no es una lista")
    valid = []
    try:
        for level in levels:
            p, q = Decimal(level["price"]), Decimal(level["size"])
            if not p.is_finite() or not q.is_finite() or not (0 < p < 1) or q <= 0:
                raise ValueError("nivel ask inválido")
            valid.append((p, q))
    except (KeyError, TypeError, InvalidOperation) as exc:
        raise ValueError("nivel ask inválido") from exc
    if not valid:
        return None
    price = min(p for p, _ in valid)
    return price, sum((q for p, q in valid if p == price), Decimal(0))


def summarize_book(book, condition, asset):
    if not isinstance(book, dict) or book.get("market") != condition or book.get("asset_id") != asset:
        raise ValueError("identificadores de libro no coinciden")
    ask = best_ask(book.get("asks"))
    return {"asset_id": asset, "source_timestamp": book.get("timestamp"),
            "best_ask": str(ask[0]) if ask else None, "size": str(ask[1]) if ask else None,
            "ask_levels": len(book["asks"])}


def get_json(url):
    for attempt in range(3):
        start = time.monotonic()
        try:
            req = Request(url, headers={"User-Agent": "FinNet-observational-probe/1.0", "Accept": "application/json"})
            with urlopen(req, timeout=15) as response:
                data = json.load(response)
            return data, {"received_at_utc": now(), "elapsed_ms": round((time.monotonic()-start)*1000, 1)}
        except HTTPError as exc:
            if exc.code != 429 or attempt == 2:
                raise
            delay = exc.headers.get("Retry-After", "1")
            time.sleep(min(float(delay) if delay.isdigit() else 1, 10))
        except (URLError, TimeoutError):
            if attempt == 2:
                raise
            time.sleep(2 ** attempt)


async def observe(pair, seconds):
    import websockets
    result = {"condition_id": pair["condition_id"], "attempts": []}
    for run in range(2):
        record = {"connection": run + 1, "started_at_utc": now(), "counts": {}, "snapshots": [], "errors": []}
        result["attempts"].append(record)
        counts = Counter()
        try:
            async with websockets.connect(WS, open_timeout=15, close_timeout=3, ping_interval=None) as ws:
                await ws.send(json.dumps({"type": "market", "assets_ids": list(pair["assets"].values())}))
                deadline = time.monotonic() + seconds
                heartbeat = time.monotonic() + 10
                while time.monotonic() < deadline:
                    remaining = min(deadline, heartbeat) - time.monotonic()
                    if remaining <= 0:
                        await ws.send("PING")
                        heartbeat = time.monotonic() + 10
                        continue
                    try:
                        raw = await asyncio.wait_for(ws.recv(), remaining)
                    except asyncio.TimeoutError:
                        continue
                    received = now()
                    if raw == "PONG":
                        counts["PONG"] += 1
                        continue
                    try:
                        data = json.loads(raw)
                    except (ValueError, TypeError):
                        record["errors"].append("mensaje WebSocket no JSON")
                        continue
                    for event in data if isinstance(data, list) else [data]:
                        if not isinstance(event, dict):
                            record["errors"].append("evento WebSocket inválido")
                            continue
                        kind = event.get("event_type", "unknown")
                        counts[kind] += 1
                        if kind == "book":
                            try:
                                asset = event.get("asset_id")
                                if asset not in pair["assets"].values():
                                    raise ValueError("token inesperado")
                                snap = summarize_book(event, pair["condition_id"], asset)
                                snap["received_at_utc"] = received
                                record["snapshots"].append(snap)
                            except ValueError as exc:
                                record["errors"].append(str(exc))
        except (OSError, TimeoutError, websockets.exceptions.WebSocketException) as exc:
            record["errors"].append(f"{type(exc).__name__}: {exc}")
        record["counts"] = dict(counts)
        record["finished_at_utc"] = now()
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--markets", type=int, default=5, choices=range(5, 11))
    parser.add_argument("--seconds", type=int, default=15, choices=range(1, 61))
    args = parser.parse_args()
    report = {"started_at_utc": now(), "markets": [], "errors": [], "websocket": None,
              "limitations": ["Observación puntual; libros REST no simultáneos.", "No se calculan comisiones ni rentabilidad realizable.", "No se reconstruye ni garantiza sincronización del libro."]}
    try:
        for offset in range(0, 500, 100):
            page, timing = get_json(GAMMA + "?" + urlencode({"closed": "false", "limit": 100, "offset": offset}))
            if not isinstance(page, list):
                raise ValueError("Gamma no devolvió una lista")
            for raw in page:
                pair = market_pair(raw)
                if pair:
                    pair["gamma_received_at_utc"] = timing["received_at_utc"]
                    report["markets"].append(pair)
                    if len(report["markets"]) >= args.markets:
                        break
            if len(report["markets"]) >= args.markets or len(page) < 100:
                break
    except (OSError, ValueError, URLError) as exc:
        report["errors"].append(f"Gamma: {type(exc).__name__}: {exc}")
    for pair in report["markets"]:
        pair["books"] = {}
        for side, asset in pair["assets"].items():
            try:
                book, timing = get_json(BOOK + "?" + urlencode({"token_id": asset}))
                pair["books"][side] = summarize_book(book, pair["condition_id"], asset) | timing
            except (OSError, ValueError, URLError) as exc:
                pair["books"][side] = {"error": f"{type(exc).__name__}: {exc}", "received_at_utc": now()}
    if report["markets"]:
        report["websocket"] = asyncio.run(observe(report["markets"][0], args.seconds))
    failures = list(report["errors"])
    if len(report["markets"]) < args.markets:
        failures.append(f"Mercados válidos: {len(report['markets'])}/{args.markets}")
    for pair in report["markets"]:
        for side in ("yes", "no"):
            if "error" in pair["books"].get(side, {}):
                failures.append(f"Mercado {pair['id']} {side}: {pair['books'][side]['error']}")
    if report["websocket"]:
        assets = set(report["markets"][0]["assets"].values())
        attempts = report["websocket"]["attempts"]
        if len(attempts) != 2:
            failures.append(f"Conexiones WebSocket: {len(attempts)}/2")
        for number, attempt in enumerate(attempts, 1):
            failures.extend(f"WebSocket {number}: {error}" for error in attempt["errors"])
            observed = {snapshot["asset_id"] for snapshot in attempt["snapshots"]}
            if not assets.issubset(observed):
                failures.append(f"WebSocket {number}: faltan snapshots para {len(assets - observed)} activo(s)")
    else:
        failures.append("No se realizó la prueba WebSocket")
    report["summary"] = {"status": "failed" if failures else "success", "failures": failures}
    report["finished_at_utc"] = now()
    print(json.dumps(report, indent=2, ensure_ascii=False))
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
