"""Incoming listen + optional DTE dial. Mux routes complete frames."""

from __future__ import annotations

import asyncio
import logging

from .config import Config, DteListen
from .connection import Connection, MuxItem
from .frame import dst_addr, set_dst, set_src

log = logging.getLogger(__name__)


class ConnectionManager:
    def __init__(self, config: Config | None = None) -> None:
        self.config = config or Config()
        self.mux_in: asyncio.Queue[MuxItem] = asyncio.Queue(self.config.queue_size * 2)
        self.incoming = Connection(
            "incoming",
            mux_in=self.mux_in,
            config=self.config,
            occupancy=True,
        )
        self.dtes: dict[int, Connection] = {}
        for dte in self.config.dtes:
            self.dtes[dte.source_id] = Connection(
                dte.name,
                mux_in=self.mux_in,
                config=self.config,
                source_id=dte.source_id,
                src_override=dte.src_override,
                priority=dte.priority,
            )
        self._servers: list[asyncio.AbstractServer] = []
        self._dial_tasks: list[asyncio.Task[None]] = []
        self._mux_task: asyncio.Task[None] | None = None
        self._uart_task: asyncio.Task[None] | None = None
        self._gate_task: asyncio.Task[None] | None = None
        self._uart_wake = asyncio.Event()
        self._uart_rr: dict[int, int] = {}
        self.bound_incoming: int | None = None
        self.bound_dtes: dict[int, int] = {}
        self._outgoing: list[DteListen] = [d for d in self.config.dtes if d.host]
        self._dial_allowed = asyncio.Event()

    async def start(self) -> None:
        incoming = await asyncio.start_server(
            self._on_incoming,
            self.config.bind,
            self.config.incoming_port,
        )
        self._servers.append(incoming)
        self.bound_incoming = incoming.sockets[0].getsockname()[1]
        log.info("listen incoming %s", incoming.sockets[0].getsockname())
        for dte in self.config.dtes:
            if dte.host:
                self.bound_dtes[dte.source_id] = dte.port
                log.info("outgoing %s %s:%s (dial when incoming up)", dte.name, dte.host, dte.port)
            else:
                server = await asyncio.start_server(
                    self._dte_handler(dte),
                    self.config.bind,
                    dte.port,
                )
                self._servers.append(server)
                port = server.sockets[0].getsockname()[1]
                self.bound_dtes[dte.source_id] = port
                log.info("listen %s %s", dte.name, server.sockets[0].getsockname())
        self._mux_task = asyncio.create_task(self._mux_loop(), name="mux")
        self._uart_task = asyncio.create_task(self._uart_loop(), name="uart")
        self._gate_task = asyncio.create_task(self._incoming_gate(), name="incoming-gate")

    async def stop(self) -> None:
        if self._gate_task is not None:
            self._gate_task.cancel()
            await asyncio.gather(self._gate_task, return_exceptions=True)
            self._gate_task = None
        await self._teardown_outgoing()
        if self._uart_task is not None:
            self._uart_task.cancel()
            await asyncio.gather(self._uart_task, return_exceptions=True)
            self._uart_task = None
        if self._mux_task is not None:
            self._mux_task.cancel()
            await asyncio.gather(self._mux_task, return_exceptions=True)
            self._mux_task = None
        for server in self._servers:
            server.close()
        await asyncio.gather(*(s.wait_closed() for s in self._servers), return_exceptions=True)
        self._servers.clear()
        await self.incoming.detach()
        for conn in self.dtes.values():
            await conn.detach()
        self._flush_mux_in()

    async def run(self) -> None:
        await self.start()
        try:
            waiters = [s.serve_forever() for s in self._servers]
            if self._gate_task is not None:
                waiters.append(self._gate_task)
            await asyncio.gather(*waiters)
        finally:
            await self.stop()

    def _start_outgoing_dials(self) -> None:
        if self._dial_tasks:
            return
        for dte in self._outgoing:
            conn = self.dtes[dte.source_id]
            conn.allow_dial()
            self._dial_tasks.append(
                asyncio.create_task(
                    conn.dial_loop(dte.host, dte.port, allowed=self._dial_allowed),
                    name=f"{dte.name}-dial",
                )
            )
            log.info("dial %s %s:%s", dte.name, dte.host, dte.port)

    async def _teardown_outgoing(self) -> None:
        for dte in self._outgoing:
            self.dtes[dte.source_id].stop_dial()
        for task in self._dial_tasks:
            task.cancel()
        if self._dial_tasks:
            await asyncio.gather(*self._dial_tasks, return_exceptions=True)
            self._dial_tasks.clear()
        for dte in self._outgoing:
            await self.dtes[dte.source_id].detach()
        if not self.incoming.alive:
            await self.incoming.detach()
        self._flush_mux_in()
        self._flush_uart()

    def _flush_mux_in(self) -> None:
        n = 0
        while True:
            try:
                self.mux_in.get_nowait()
            except asyncio.QueueEmpty:
                break
            n += 1
        if n:
            log.info("flushed %s mux_in frames", n)

    def _flush_uart(self) -> None:
        n = 0
        for conn in self.dtes.values():
            while True:
                try:
                    conn.uart_q.get_nowait()
                except asyncio.QueueEmpty:
                    break
                n += 1
        if n:
            log.info("flushed %s uart frames", n)

    async def _incoming_gate(self) -> None:
        try:
            while True:
                await self.incoming.wait_up()
                self._dial_allowed.set()
                self._start_outgoing_dials()
                await self.incoming.wait_down()
                self._dial_allowed.clear()
                try:
                    await asyncio.wait_for(
                        self.incoming.wait_up(),
                        timeout=self.config.incoming_holdoff_s,
                    )
                    self._dial_allowed.set()
                except asyncio.TimeoutError:
                    if self.incoming.alive:
                        self._dial_allowed.set()
                        continue
                    log.info(
                        "incoming down for %.1fs, teardown outgoing",
                        self.config.incoming_holdoff_s,
                    )
                    await self._teardown_outgoing()
        except asyncio.CancelledError:
            raise

    def _dte_handler(self, dte: DteListen):
        conn = self.dtes[dte.source_id]

        async def _on_dte(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
            await conn.attach(reader, writer)

        return _on_dte

    async def _on_incoming(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        await self.incoming.attach(reader, writer)

    async def _mux_loop(self) -> None:
        while True:
            conn, frame = await self.mux_in.get()
            try:
                self._route(conn, frame)
            except Exception:
                log.exception("mux route failed")

    def _route(self, conn: Connection, frame: bytes) -> None:
        if conn is self.incoming:
            dst = dst_addr(frame)
            dte = self.dtes.get(dst)
            if dte is None:
                log.info(
                    "incoming drop packet: dst=%s matches no DTE (%s bytes)",
                    dst,
                    len(frame),
                )
                return
            out = frame
            if dte.src_override is not None and dst == dte.src_override:
                out = set_dst(frame, 1)
            dte.enqueue_transmit(out)
            return
        if not self.incoming.alive:
            log.info(
                "%s drop packet: incoming down (%s bytes)",
                conn.name,
                len(frame),
            )
            return
        out = frame
        if conn.src_override is not None:
            out = set_src(frame, conn.src_override)
        conn.enqueue_uart(out)
        self._uart_wake.set()

    def _pick_uart(self) -> bytes | None:
        waiting = [c for c in self.dtes.values() if not c.uart_q.empty()]
        if not waiting:
            return None
        level = min(c.priority for c in waiting)
        same = [c for c in waiting if c.priority == level]
        same.sort(key=lambda c: c.source_id or 0)
        rr = self._uart_rr.get(level, 0)
        conn = same[rr % len(same)]
        self._uart_rr[level] = rr + 1
        try:
            return conn.uart_q.get_nowait()
        except asyncio.QueueEmpty:
            return None

    async def _uart_loop(self) -> None:
        while True:
            frame = self._pick_uart()
            if frame is None:
                self._uart_wake.clear()
                frame = self._pick_uart()
                if frame is None:
                    await self._uart_wake.wait()
                    continue
            if not self.incoming.alive:
                log.info("uart drop packet: incoming down (%s bytes)", len(frame))
                continue
            self.incoming.enqueue_transmit(frame)
            await self.incoming.wait_tx_idle()
