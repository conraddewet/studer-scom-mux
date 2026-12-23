"""Residual SCOM parse. One instance per Connection. feed() must not sleep."""

from __future__ import annotations

import time
from dataclasses import dataclass

from .frame import HEADER_LEN, SOF, checksum

DEFAULT_IDLE_S = 210.0


@dataclass(frozen=True)
class ParseDrop:
    reason: str
    n: int | None = None
    skipped: int = 1


class ResidualParser:
    def __init__(self, *, idle_s: float = DEFAULT_IDLE_S) -> None:
        self.idle_s = idle_s
        self._buf = bytearray()
        self.last_rx: float | None = None
        self.drops: list[ParseDrop] = []

    def reset(self) -> None:
        self._buf.clear()
        self.last_rx = None
        self.drops.clear()

    def take_drops(self) -> list[ParseDrop]:
        out = self.drops
        self.drops = []
        return out

    def feed(self, chunk: bytes, *, now: float | None = None) -> list[bytes]:
        clock = time.monotonic if now is None else (lambda: now)
        if chunk:
            self._buf.extend(chunk)
            self.last_rx = clock()
        return self._drain(clock())

    def _idle_expired(self, now: float) -> bool:
        if self.last_rx is None:
            return False
        return (now - self.last_rx) > self.idle_s

    def _drop1(self, reason: str, *, n: int | None = None) -> None:
        self.drops.append(ParseDrop(reason=reason, n=n, skipped=1))
        del self._buf[0]

    def _drain(self, now: float) -> list[bytes]:
        emitted: list[bytes] = []
        buf = self._buf
        while buf:
            if buf[0] != SOF:
                i = 1
                while i < len(buf) and buf[i] != SOF:
                    i += 1
                self.drops.append(ParseDrop(reason="not SOF", skipped=i))
                del buf[:i]
                continue
            if len(buf) < HEADER_LEN:
                if self._idle_expired(now):
                    self._drop1("idle incomplete header")
                    continue
                return emitted
            if checksum(bytes(buf[1:12])) != bytes(buf[12:14]):
                self._drop1("header checksum")
                continue
            n = int.from_bytes(buf[10:12], "little")
            need = HEADER_LEN + n + 2
            if len(buf) < need:
                if self._idle_expired(now):
                    self._drop1("idle incomplete payload", n=n)
                    continue
                return emitted
            payload = bytes(buf[14 : 14 + n])
            if checksum(payload) != bytes(buf[14 + n : need]):
                self._drop1("data checksum", n=n)
                continue
            emitted.append(bytes(buf[:need]))
            del buf[:need]
        return emitted
