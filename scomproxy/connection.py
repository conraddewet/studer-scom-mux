"""One TCP session: residual parse, FIFO queues, one recv task and one send task."""

from __future__ import annotations

import asyncio
import logging
import socket
from typing import TYPE_CHECKING

from .parser import ResidualParser

if TYPE_CHECKING:
    from .config import Config

log = logging.getLogger(__name__)

MuxItem = tuple["Connection", bytes]


class Connection:
    def __init__(
        self,
        name: str,
        *,
        mux_in: asyncio.Queue[MuxItem],
        config: Config,
        source_id: int | None = None,
        src_override: int | None = None,
        occupancy: bool = False,
        priority: int = 1,
    ) -> None:
        self.name = name
        self.source_id = source_id
        self.src_override = src_override
        self.priority = priority
        self.occupancy = occupancy
        self.uart_q: asyncio.Queue[bytes] = asyncio.Queue(config.queue_size)
        self._mux_in = mux_in
        self._config = config
        self.parser = ResidualParser()
        self.reader: asyncio.StreamReader | None = None
        self.writer: asyncio.StreamWriter | None = None
        self._transmit: asyncio.Queue[bytes] = asyncio.Queue(config.queue_size)
        self._occupancy = asyncio.Semaphore(0)
        self._tx_idle = asyncio.Event()
        self._tx_idle.set()
        self._recv_task: asyncio.Task[None] | None = None
        self._send_task: asyncio.Task[None] | None = None
        self._stop_dial = False
        self._gone = asyncio.Event()
        self._gone.set()
        self._up = asyncio.Event()

    @property
    def alive(self) -> bool:
        return self.writer is not None and not self.writer.is_closing()

    def _mark_up(self) -> None:
        self._gone.clear()
        self._up.set()

    def _mark_down(self) -> None:
        self._up.clear()
        self._gone.set()

    async def wait_up(self) -> None:
        await self._up.wait()

    async def wait_down(self) -> None:
        await self._gone.wait()

    def enqueue_transmit(self, frame: bytes) -> None:
        if not self.alive:
            log.info(
                "%s drop packet: not connected (%s bytes)",
                self.name,
                len(frame),
            )
            return
        try:
            self._transmit.put_nowait(frame)
            self._tx_idle.clear()
        except asyncio.QueueFull:
            log.warning(
                "%s drop packet: transmit full (%s bytes)",
                self.name,
                len(frame),
            )

    def enqueue_uart(self, frame: bytes) -> None:
        try:
            self.uart_q.put_nowait(frame)
        except asyncio.QueueFull:
            log.warning(
                "%s drop packet: uart queue full (%s bytes)",
                self.name,
                len(frame),
            )

    async def wait_tx_idle(self) -> None:
        await self._tx_idle.wait()

    async def attach(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        await self.detach()
        self.reader = reader
        self.writer = writer
        sock = writer.get_extra_info("socket")
        if sock is not None:
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE, 1)
        peer = writer.get_extra_info("peername")
        log.info("%s connected %s", self.name, peer)
        self._mark_up()
        self._recv_task = asyncio.create_task(self._recv_loop(), name=f"{self.name}-recv")
        self._send_task = asyncio.create_task(self._send_loop(), name=f"{self.name}-send")

    async def detach(self) -> None:
        tasks = [t for t in (self._recv_task, self._send_task) if t is not None]
        self._recv_task = None
        self._send_task = None
        for task in tasks:
            task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        writer = self.writer
        self.reader = None
        self.writer = None
        if writer is not None:
            writer.close()
            try:
                await asyncio.wait_for(writer.wait_closed(), timeout=1.0)
            except Exception:
                pass
        self.parser.reset()
        self._flush_queue(self._transmit)
        self._flush_queue(self.uart_q)
        self._occupancy = asyncio.Semaphore(0)
        self._tx_idle.set()
        self._mark_down()
        # Shared mux_in (received) is flushed by ConnectionManager on incoming-loss teardown.

    def _log_parse_drops(self) -> None:
        for drop in self.parser.take_drops():
            extra = f" N={drop.n}" if drop.n is not None and "N=" not in drop.reason else ""
            log.warning(
                "%s drop header: %s%s (skipped %s byte%s)",
                self.name,
                drop.reason,
                extra,
                drop.skipped,
                "" if drop.skipped == 1 else "s",
            )

    def _flush_queue(self, q: asyncio.Queue[bytes]) -> None:
        while True:
            try:
                q.get_nowait()
            except asyncio.QueueEmpty:
                break

    async def _recv_loop(self) -> None:
        assert self.reader is not None
        idle = self.parser.idle_s
        try:
            while True:
                try:
                    data = await asyncio.wait_for(self.reader.read(4096), timeout=min(60.0, idle))
                except asyncio.TimeoutError:
                    self.parser.feed(b"")
                    self._log_parse_drops()
                    continue
                if not data:
                    log.info("%s peer closed", self.name)
                    return
                for frame in self.parser.feed(data):
                    if self.occupancy:
                        self._occupancy.release()
                    try:
                        self._mux_in.put_nowait((self, frame))
                    except asyncio.QueueFull:
                        log.warning(
                            "%s drop packet: mux_in full (%s bytes)",
                            self.name,
                            len(frame),
                        )
                self._log_parse_drops()
        except asyncio.CancelledError:
            raise
        except Exception:
            log.exception("%s recv failed", self.name)
        finally:
            writer = self.writer
            if writer is not None and not writer.is_closing():
                writer.close()
            self._mark_down()

    async def _send_loop(self) -> None:
        try:
            while True:
                frame = await self._transmit.get()
                writer = self.writer
                if writer is None:
                    continue
                writer.write(frame)
                await writer.drain()
                if self.occupancy:
                    try:
                        await asyncio.wait_for(
                            self._occupancy.acquire(),
                            timeout=self._config.occupancy_s,
                        )
                    except asyncio.TimeoutError:
                        log.debug("%s occupancy timeout after send", self.name)
                if self._transmit.empty():
                    self._tx_idle.set()
        except asyncio.CancelledError:
            raise
        except Exception:
            log.exception("%s send failed", self.name)
        finally:
            writer = self.writer
            if writer is not None and not writer.is_closing():
                writer.close()
            self._mark_down()

    def allow_dial(self) -> None:
        self._stop_dial = False

    def stop_dial(self) -> None:
        self._stop_dial = True
        self._mark_down()

    async def dial_loop(
        self,
        host: str,
        port: int,
        allowed: asyncio.Event | None = None,
    ) -> None:
        """TCP client to a DTE server. Retry until stop_dial. No new dial while allowed is clear."""
        delay = 1.0
        while not self._stop_dial:
            if allowed is not None and not allowed.is_set():
                await allowed.wait()
                if self._stop_dial:
                    return
                delay = 1.0
            try:
                reader, writer = await asyncio.wait_for(
                    asyncio.open_connection(host, port),
                    timeout=10.0,
                )
            except Exception as exc:
                log.info("%s dial %s:%s failed: %s", self.name, host, port, exc)
                if self._stop_dial:
                    return
                await asyncio.sleep(delay)
                delay = min(5.0, delay * 2)
                continue
            delay = 1.0
            log.info("%s dialed %s:%s", self.name, host, port)
            await self.attach(reader, writer)
            await self._gone.wait()
            await self.detach()
            if self._stop_dial:
                return
            await asyncio.sleep(0.05)
