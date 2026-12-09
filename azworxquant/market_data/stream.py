"""Public chart tick capture and offset checks, not a closed-bar source."""
from dataclasses import dataclass
from datetime import datetime, timezone
import json
import os

from .core import (CHANNEL, DataError, GateBlocked, PayloadError, QualityError,
                   RawStore, Receipt, TransportError, decode, epoch_seconds, fixed, utc,
                   reconcile, HOUR, hour)
from .recovery import RecoveryJournal, TTL
import time

URL = "wss://ws3.indodax.com/ws/"
MAX_FRAMES = 1000


def subscribe() -> dict:
    return {"method": 1, "params": {"channel": CHANNEL}, "id": 2}


def ping() -> dict:
    return {"method": 7, "id": 3}


@dataclass(frozen=True)
class Tick:
    timestamp: datetime
    sequence: int
    price: str
    volume: str


class StreamTracker:
    """One connection epoch. Any discontinuity requires REST catch-up and a fresh epoch."""
    def __init__(self, store: RawStore, *, fixture: bool = True, clock=None, monotonic=None):
        self.store = store
        self.fixture = fixture
        self.epoch = None
        self.offset = None
        self.last_key = None
        self.last_tick = None
        self.last_receipt = None
        self.needs_recovery = True
        self._permit = None
        self._generation = None
        self._deadline = None
        self.clock = clock or (lambda: datetime.now(timezone.utc))
        self.monotonic = monotonic or time.monotonic
        self.journal = RecoveryJournal(store, fixture)

    def recover(self, checkpoint_id, now):
        self.disconnect()
        now = utc(now)
        if now != utc(self.clock()):
            # For real-time callers capture the clock via the tracker.
            # Fixture clocks can be fixed; allow a short scheduling margin.
            if abs((utc(self.clock())-now).total_seconds()) > 1:
                raise QualityError("Recovery clock mismatch")
        self._generation = self.journal.issue(checkpoint_id, now)
        self._permit = checkpoint_id
        self._deadline = self.monotonic() + TTL.total_seconds()
        return checkpoint_id

    def begin(self, ack: bytes) -> None:
        if self._permit is None or self._generation is None:
            self.disconnect()
            raise QualityError("Verified REST recovery required before subscription")
        self._permit = None
        try:
            if self.monotonic() >= self._deadline:
                raise QualityError("Recovery permit expired")
            self.journal.consume(self._generation, self.clock())
            obj = decode(ack)
            r = obj["result"]
            if obj["id"] != 2 or r["recoverable"] is not True:
                raise PayloadError("Unexpected subscription acknowledgement")
            if not isinstance(r["epoch"], str) or not r["epoch"] or type(r["offset"]) is not int or r["offset"] < 0:
                raise PayloadError("Invalid epoch/offset")
            self.epoch, self.offset = r["epoch"], r["offset"]
            self.last_key = self.last_tick = self.last_receipt = None
            self.needs_recovery = False
        except (KeyError, TypeError, ValueError) as exc:
            self.disconnect()
            if isinstance(exc, DataError):
                raise
            raise PayloadError("Invalid subscription acknowledgement") from exc

    def disconnect(self) -> None:
        generation = self._generation
        self._generation = self._permit = self._deadline = None
        self.needs_recovery = True
        self.journal.invalidate(generation)

    def ingest(self, payload: bytes, received: datetime) -> tuple[Tick, ...]:
        try:
            key = self.store.put(Receipt("fixture" if self.fixture else "public", CHANNEL,
                                         {"channel": CHANNEL}, received, 200, payload))
        except (DataError, OSError):
            self.disconnect()
            raise
        try:
            if self.needs_recovery:
                raise QualityError("Stream needs recovery")
            self.journal.observe(self._generation, received)
            obj = decode(payload)
            result = obj["result"]
            if result["channel"] != CHANNEL:
                raise QualityError("Wrong stream channel")
            packet = result["data"]
            offset = packet["offset"]
            if type(offset) is not int or offset < 0:
                raise PayloadError("Invalid stream offset")
            if self.last_receipt is not None and received < self.last_receipt:
                raise QualityError("Stream receipt regression")
            if offset == self.offset and self.last_key is not None:
                if self.store.read(self.last_key).payload == payload:
                    self.last_receipt = received
                    return ()
                raise QualityError("Conflicting stream offset")
            if offset != self.offset + 1:
                raise QualityError("Stream offset gap/regression")
            values = packet["data"]
            if not isinstance(values, list) or not values:
                raise PayloadError("Expected nonempty ticks")
            ticks = []
            previous = self.last_tick
            for row in values:
                if not isinstance(row, list) or len(row) != 4 or type(row[1]) is not int or row[1] < 0:
                    raise PayloadError("Invalid tick")
                tick = Tick(epoch_seconds(row[0]), row[1], fixed(row[2]), fixed(row[3]))
                if tick.price == "0" or tick.timestamp > utc(received):
                    raise QualityError("Invalid tick time/price")
                if previous and (tick.timestamp < previous.timestamp or tick.sequence <= previous.sequence):
                    raise QualityError("Tick timestamp/sequence regression")
                ticks.append(tick)
                previous = tick
            self.offset, self.last_key, self.last_tick, self.last_receipt = offset, key, previous, received
            return tuple(ticks)
        except (KeyError, TypeError, ValueError) as exc:
            self.disconnect()
            self.store.quarantine("Stream rejection", [key])
            if isinstance(exc, DataError):
                raise
            raise PayloadError("Malformed stream frame") from exc


def session(tracker, socket, *, auth_token, max_frames=100, clock=None):
    """Protocol driver for a bounded, synchronous session; socket injection is for fixtures."""
    if not tracker.fixture:
        tracker.store.require_public()
    if type(max_frames) is not int or not 1 <= max_frames <= MAX_FRAMES:
        raise DataError("Frame budget exceeded")
    clock = clock or (lambda: datetime.now(timezone.utc))

    def recv():
        message = socket.recv(timeout=10)
        return message.encode("utf-8") if isinstance(message, str) else message

    if tracker._permit is None:
        raise QualityError("REST recovery required before session")
    try:
        socket.send(json.dumps({"params": {"token": auth_token}, "id": 1}))
        ack = decode(recv())
        if not isinstance(ack, dict) or ack.get("id") != 1 or "error" in ack or not isinstance(ack.get("result"), dict):
            raise PayloadError("Authentication acknowledgement rejected")
        socket.send(json.dumps(subscribe()))
        tracker.begin(recv())
        ticks = []
        for _ in range(max_frames):
            ticks.extend(tracker.ingest(recv(), clock()))
        return tuple(ticks)
    except (DataError, OSError, TimeoutError):
        raise
    finally:
        tracker.disconnect()


def capture_public(store: RawStore, public_documented_token: str, *, max_frames: int = 100,
                   clock=None):
    """Only the documented static public token is accepted; no private API.
    Candidate transport remains gated by rights, semantics and explicit dependency review.
    """
    from hashlib import sha256
    from importlib.metadata import version, PackageNotFoundError
    store.require_public()
    raise GateBlocked("Live transport disabled until protocol and dependency audit")
    # Pin the digest of the publicly documented production static token.
    if not isinstance(public_documented_token, str) or sha256(public_documented_token.encode()).hexdigest() != PUBLIC_TOKEN_HASH:
        raise GateBlocked("Only documented public token accepted")
    try:
        if version("websockets") != "16.0":
            raise GateBlocked("Unexpected websocket dependency version")
        from websockets.sync.client import connect
        from websockets.exceptions import WebSocketException
    except (ImportError, PackageNotFoundError) as exc:
        raise GateBlocked("Pinned websocket dependency missing") from exc
    try:
        # No automatic redirect in the synchronous client; proxy disabled.
        with connect(URL, proxy=None, open_timeout=10, close_timeout=3,
                     max_size=2 * 1024 * 1024, ping_interval=20, ping_timeout=10) as socket:
            return session(StreamTracker(store, fixture=False), socket,
                           auth_token=public_documented_token, max_frames=max_frames, clock=clock)
    except (OSError, TimeoutError, WebSocketException) as exc:
        raise TransportError("Public websocket session failed; REST recovery required") from exc


# Public token digest, not a credential; computed from official documentation.
# Remains empty until independently verified; public connection fails closed.
PUBLIC_TOKEN_HASH = ""
