"""Incoming listen plus optional DTE listen or DTE dial. Official incoming is 4002."""

from __future__ import annotations

import os
from dataclasses import dataclass, field


@dataclass(frozen=True)
class DteListen:
    name: str
    port: int
    source_id: int
    src_override: int | None = None
    host: str | None = None
    priority: int = 1


def _env_int(name: str, default: int) -> int:
    raw = os.environ.get(name)
    if raw is None or raw == "":
        return default
    return int(raw)


def _env_optional_int(name: str) -> int | None:
    raw = os.environ.get(name)
    if raw is None or raw == "":
        return None
    return int(raw)


@dataclass
class Config:
    bind: str = "0.0.0.0"
    incoming_port: int = 4002
    queue_size: int = 32
    occupancy_s: float = 5.0
    incoming_holdoff_s: float = 1.0
    dtes: list[DteListen] = field(default_factory=list)

    @classmethod
    def from_env(cls) -> Config:
        dtes: list[DteListen] = []
        dte1 = _env_optional_int("SCOMPROXY_DTE1_PORT")
        if dte1 is not None:
            dtes.append(
                DteListen(
                    name="dte-1",
                    port=dte1,
                    source_id=_env_int("SCOMPROXY_DTE1_SOURCE", 1),
                    src_override=_env_optional_int("SCOMPROXY_DTE1_SRC_OVERRIDE"),
                    host=os.environ.get("SCOMPROXY_DTE1_HOST") or None,
                    priority=_env_int("SCOMPROXY_DTE1_PRIORITY", 0),
                )
            )
        dte2 = _env_optional_int("SCOMPROXY_DTE2_PORT")
        if dte2 is not None:
            dtes.append(
                DteListen(
                    name="dte-10",
                    port=dte2,
                    source_id=_env_int("SCOMPROXY_DTE2_SOURCE", 10),
                    src_override=_env_optional_int("SCOMPROXY_DTE2_SRC_OVERRIDE"),
                    host=os.environ.get("SCOMPROXY_DTE2_HOST") or None,
                    priority=_env_int("SCOMPROXY_DTE2_PRIORITY", 1),
                )
            )
        return cls(
            bind=os.environ.get("SCOMPROXY_BIND", "0.0.0.0"),
            incoming_port=_env_int("SCOMPROXY_INCOMING_PORT", 4002),
            queue_size=_env_int("SCOMPROXY_QUEUE_SIZE", 32),
            occupancy_s=float(os.environ.get("SCOMPROXY_OCCUPANCY_S", "5.0")),
            incoming_holdoff_s=float(os.environ.get("SCOMPROXY_INCOMING_HOLDOFF_S", "1.0")),
            dtes=dtes,
        )
