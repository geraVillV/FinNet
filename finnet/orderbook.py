"""Libros observacionales para un mercado binario.

Los timestamps iguales se aplican en orden de recepción. No existe un número
de secuencia documentado que permita demostrar ausencia de mensajes perdidos.
"""
from dataclasses import dataclass, field
from decimal import Decimal, InvalidOperation
from enum import Enum


class BookStatus(str, Enum):
    WAITING_SNAPSHOT = "WAITING_SNAPSHOT"
    READY = "READY"
    DESYNCED = "DESYNCED"


class InvalidEvent(ValueError):
    """Evento no confiable; el mercado requiere una nueva conexión."""


@dataclass
class TokenBook:
    bids: dict = field(default_factory=dict)
    asks: dict = field(default_factory=dict)
    source_timestamp: int | None = None
    received_at: float | None = None
    book_hash: str | None = None
    has_snapshot: bool = False


@dataclass(frozen=True)
class BookSnapshot:
    asks: tuple
    source_timestamp: int | None
    received_at: float | None
    has_snapshot: bool


@dataclass(frozen=True)
class MarketSnapshot:
    condition_id: str
    yes_token: str
    no_token: str
    status: BookStatus
    connection_id: int
    yes: BookSnapshot
    no: BookSnapshot


def _number(value, *, price=False, allow_zero=False):
    if not isinstance(value, str):
        raise InvalidEvent("precio o tamaño no es una cadena decimal")
    try:
        number = Decimal(value)
        if not number.is_finite() or (price and not 0 < number < 1) or (not price and (number < 0 or (number == 0 and not allow_zero))):
            raise InvalidEvent("precio o tamaño fuera de rango")
        return number
    except InvalidOperation as exc:
        raise InvalidEvent("decimal inválido") from exc


def _timestamp(value):
    if not isinstance(value, str) or not value.isascii() or not value.isdigit():
        raise InvalidEvent("timestamp inválido")
    return int(value)


def _levels(value):
    if not isinstance(value, list):
        raise InvalidEvent("niveles no son una lista")
    result = {}
    for level in value:
        if not isinstance(level, dict) or "price" not in level or "size" not in level:
            raise InvalidEvent("nivel inválido")
        price = _number(level["price"], price=True)
        if price in result:
            raise InvalidEvent("precio duplicado en snapshot")
        result[price] = _number(level["size"])
    return result


class MarketBook:
    def __init__(self, condition_id: str, yes_token: str, no_token: str):
        if not all(isinstance(x, str) and x for x in (condition_id, yes_token, no_token)) or yes_token == no_token:
            raise ValueError("mercado o tokens inválidos")
        self.condition_id = condition_id
        self.yes_token, self.no_token = yes_token, no_token
        self.books = {yes_token: TokenBook(), no_token: TokenBook()}
        self.status = BookStatus.DESYNCED
        self.connection_id = 0

    def begin_connection(self):
        self.connection_id += 1
        self.books = {self.yes_token: TokenBook(), self.no_token: TokenBook()}
        self.status = BookStatus.WAITING_SNAPSHOT

    def disconnect(self):
        self.status = BookStatus.DESYNCED

    def snapshot(self):
        """Copia síncrona: invocar en el mismo hilo que procesa los eventos."""
        def copy(token):
            book = self.books[token]
            return BookSnapshot(tuple(sorted(book.asks.items())), book.source_timestamp,
                                book.received_at, book.has_snapshot)
        return MarketSnapshot(self.condition_id, self.yes_token, self.no_token,
                              self.status, self.connection_id,
                              copy(self.yes_token), copy(self.no_token))

    def process(self, event: dict, received_at: float):
        """Aplicar un mensaje de la conexión actual; falla cerrada ante anomalías."""
        if self.status == BookStatus.DESYNCED:
            raise InvalidEvent("conexión desincronizada")
        try:
            self._process(event, received_at)
        except (InvalidEvent, KeyError, TypeError) as exc:
            self.disconnect()
            raise InvalidEvent(str(exc)) from exc

    def _process(self, event, received_at):
        if not isinstance(event, dict) or event.get("market") != self.condition_id:
            raise InvalidEvent("mercado incorrecto")
        timestamp = _timestamp(event.get("timestamp"))
        kind = event.get("event_type")
        if kind == "book":
            asset = event.get("asset_id")
            if asset not in self.books:
                raise InvalidEvent("activo incorrecto")
            old = self.books[asset]
            if old.source_timestamp is not None and timestamp < old.source_timestamp:
                raise InvalidEvent("snapshot anterior")
            bids, asks = _levels(event.get("bids")), _levels(event.get("asks"))
            hash_value = event.get("hash")
            if hash_value is not None and not isinstance(hash_value, str):
                raise InvalidEvent("hash inválido")
            self.books[asset] = TokenBook(bids, asks, timestamp, received_at, hash_value, True)
        elif kind == "price_change":
            changes = event.get("price_changes")
            if not isinstance(changes, list) or not changes:
                raise InvalidEvent("price_changes inválido")
            parsed = []
            for item in changes:
                if not isinstance(item, dict) or item.get("asset_id") not in self.books or item.get("side") not in ("BUY", "SELL"):
                    raise InvalidEvent("activo o lado incorrecto")
                book = self.books[item["asset_id"]]
                if book.has_snapshot and timestamp < book.source_timestamp:
                    raise InvalidEvent("actualización anterior")
                price = _number(item["price"], price=True)
                size = _number(item["size"], allow_zero=True)
                parsed.append((book, item["side"], price, size))
            for book, side, price, size in parsed:
                if not book.has_snapshot:
                    continue
                levels = book.bids if side == "BUY" else book.asks
                if size == 0:
                    levels.pop(price, None)
                else:
                    levels[price] = size
                book.source_timestamp, book.received_at = timestamp, received_at
                # El hash de price_change identifica una orden, no el snapshot.
                book.book_hash = None
        else:
            raise InvalidEvent("tipo de evento no soportado")
        self.status = BookStatus.READY if all(book.has_snapshot for book in self.books.values()) else BookStatus.WAITING_SNAPSHOT
