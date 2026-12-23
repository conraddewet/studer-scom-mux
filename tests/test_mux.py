"""Local sockets into the mux: 4002 stand-in plus two DTE listeners."""

import asyncio
import unittest

from scomproxy.config import Config, DteListen
from scomproxy.frame import assemble_frame, dst_addr, payload as frame_payload, src_addr
from scomproxy.manager import ConnectionManager
from scomproxy.parser import ResidualParser


async def _read_frame(reader: asyncio.StreamReader) -> bytes:
    parser = ResidualParser()
    while True:
        data = await asyncio.wait_for(reader.read(4096), timeout=2.0)
        if not data:
            raise EOFError("peer closed before a frame")
        frames = parser.feed(data)
        if frames:
            return frames[0]


class MuxTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.cfg = Config(
            bind="127.0.0.1",
            incoming_port=0,
            dtes=[
                DteListen(name="dte-1", port=0, source_id=1, src_override=None, priority=0),
                DteListen(name="dte-10", port=0, source_id=10, src_override=10, priority=1),
            ],
        )
        self.mgr = ConnectionManager(self.cfg)
        await self.mgr.start()

    async def _wait_alive(self, conn, label: str) -> None:
        for _ in range(50):
            if conn.alive:
                return
            await asyncio.sleep(0.02)
        self.fail(f"{label} did not attach")

    async def asyncTearDown(self) -> None:
        await self.mgr.stop()

    async def test_dte10_src_patched_and_reply_by_dst(self) -> None:
        host = "127.0.0.1"
        moxa_r, moxa_w = await asyncio.open_connection(host, self.mgr.bound_incoming)
        dte10_r, dte10_w = await asyncio.open_connection(host, self.mgr.bound_dtes[10])
        await self._wait_alive(self.mgr.incoming, "incoming")
        await self._wait_alive(self.mgr.dtes[10], "dte-10")
        try:
            req = assemble_frame(src=1, dst=101, payload=b"\x00\x01")
            dte10_w.write(req)
            await dte10_w.drain()
            on_uart = await _read_frame(moxa_r)
            self.assertEqual(src_addr(on_uart), 10)
            self.assertEqual(dst_addr(on_uart), 101)

            reply = assemble_frame(src=101, dst=10, payload=b"\x02")
            moxa_w.write(reply)
            await moxa_w.drain()
            to_dte = await _read_frame(dte10_r)
            self.assertEqual(src_addr(to_dte), 101)
            self.assertEqual(dst_addr(to_dte), 1)
        finally:
            moxa_w.close()
            dte10_w.close()
            await moxa_w.wait_closed()
            await dte10_w.wait_closed()

    async def test_dte1_src_unchanged(self) -> None:
        host = "127.0.0.1"
        moxa_r, moxa_w = await asyncio.open_connection(host, self.mgr.bound_incoming)
        dte1_r, dte1_w = await asyncio.open_connection(host, self.mgr.bound_dtes[1])
        await self._wait_alive(self.mgr.incoming, "incoming")
        await self._wait_alive(self.mgr.dtes[1], "dte-1")
        try:
            req = assemble_frame(src=1, dst=501, payload=b"\xaa")
            dte1_w.write(req)
            await dte1_w.drain()
            on_uart = await _read_frame(moxa_r)
            self.assertEqual(src_addr(on_uart), 1)
            self.assertEqual(dst_addr(on_uart), 501)

            reply = assemble_frame(src=501, dst=1, payload=b"\x00")
            moxa_w.write(reply)
            await moxa_w.drain()
            to_dte = await _read_frame(dte1_r)
            self.assertEqual(dst_addr(to_dte), 1)
        finally:
            moxa_w.close()
            dte1_w.close()
            await moxa_w.wait_closed()
            await dte1_w.wait_closed()

    async def test_outgoing_dte_dial(self) -> None:
        accepted: asyncio.Future[tuple[asyncio.StreamReader, asyncio.StreamWriter]] = (
            asyncio.get_running_loop().create_future()
        )

        async def on_dte(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
            if not accepted.done():
                accepted.set_result((reader, writer))

        server = await asyncio.start_server(on_dte, "127.0.0.1", 0)
        dte_port = server.sockets[0].getsockname()[1]
        mgr = ConnectionManager(
            Config(
                bind="127.0.0.1",
                incoming_port=0,
                dtes=[
                    DteListen(
                        name="dte-1",
                        port=dte_port,
                        source_id=1,
                        host="127.0.0.1",
                    )
                ],
            )
        )
        await mgr.start()
        try:
            moxa_r, moxa_w = await asyncio.open_connection("127.0.0.1", mgr.bound_incoming)
            dte_r, dte_w = await asyncio.wait_for(accepted, timeout=2.0)
            await self._wait_alive(mgr.incoming, "incoming")
            await self._wait_alive(mgr.dtes[1], "dte-1")
            req = assemble_frame(src=1, dst=501, payload=b"\xaa")
            dte_w.write(req)
            await dte_w.drain()
            on_uart = await _read_frame(moxa_r)
            self.assertEqual(src_addr(on_uart), 1)
            self.assertEqual(dst_addr(on_uart), 501)
            reply = assemble_frame(src=501, dst=1, payload=b"\x00")
            moxa_w.write(reply)
            await moxa_w.drain()
            to_dte = await _read_frame(dte_r)
            self.assertEqual(dst_addr(to_dte), 1)
            moxa_w.close()
            dte_w.close()
            await moxa_w.wait_closed()
            await dte_w.wait_closed()
        finally:
            await mgr.stop()
            server.close()
            await server.wait_closed()

    async def test_outgoing_closes_when_incoming_down_and_flushes(self) -> None:
        accepted: asyncio.Queue[tuple[asyncio.StreamReader, asyncio.StreamWriter]] = asyncio.Queue()

        async def on_dte(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
            await accepted.put((reader, writer))

        server = await asyncio.start_server(on_dte, "127.0.0.1", 0)
        dte_port = server.sockets[0].getsockname()[1]
        mgr = ConnectionManager(
            Config(
                bind="127.0.0.1",
                incoming_port=0,
                incoming_holdoff_s=0.05,
                dtes=[
                    DteListen(
                        name="dte-1",
                        port=dte_port,
                        source_id=1,
                        host="127.0.0.1",
                    )
                ],
            )
        )
        await mgr.start()
        try:
            _moxa_r, moxa_w = await asyncio.open_connection("127.0.0.1", mgr.bound_incoming)
            dte_r, dte_w = await asyncio.wait_for(accepted.get(), timeout=2.0)
            await self._wait_alive(mgr.dtes[1], "dte-1")
            leftover = assemble_frame(src=1, dst=501, payload=b"\xee")
            moxa_w.close()
            await asyncio.wait_for(moxa_w.wait_closed(), timeout=1.0)
            mgr.mux_in.put_nowait((mgr.dtes[1], leftover))
            eof = await asyncio.wait_for(dte_r.read(1), timeout=1.0)
            self.assertEqual(eof, b"")
            self.assertFalse(mgr.dtes[1].alive)
            self.assertEqual(mgr.dtes[1]._transmit.qsize(), 0)
            self.assertTrue(mgr.mux_in.empty())
            dte_w.close()
            await asyncio.wait_for(dte_w.wait_closed(), timeout=1.0)
        finally:
            await mgr.stop()
            server.close()
            await server.wait_closed()

    async def test_outgoing_survives_incoming_blip(self) -> None:
        accepted: asyncio.Queue[tuple[asyncio.StreamReader, asyncio.StreamWriter]] = asyncio.Queue()

        async def on_dte(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
            await accepted.put((reader, writer))

        server = await asyncio.start_server(on_dte, "127.0.0.1", 0)
        dte_port = server.sockets[0].getsockname()[1]
        mgr = ConnectionManager(
            Config(
                bind="127.0.0.1",
                incoming_port=0,
                incoming_holdoff_s=0.3,
                dtes=[
                    DteListen(
                        name="dte-1",
                        port=dte_port,
                        source_id=1,
                        host="127.0.0.1",
                    )
                ],
            )
        )
        await mgr.start()
        try:
            _moxa_r, moxa_w = await asyncio.open_connection("127.0.0.1", mgr.bound_incoming)
            dte_r, dte_w = await asyncio.wait_for(accepted.get(), timeout=2.0)
            await self._wait_alive(mgr.dtes[1], "dte-1")
            moxa_w.close()
            await moxa_w.wait_closed()
            moxa_r2, moxa_w2 = await asyncio.open_connection("127.0.0.1", mgr.bound_incoming)
            await self._wait_alive(mgr.incoming, "incoming")
            await asyncio.sleep(0.15)
            self.assertTrue(mgr.dtes[1].alive)
            self.assertTrue(accepted.empty())
            req = assemble_frame(src=1, dst=501, payload=b"\xaa")
            dte_w.write(req)
            await dte_w.drain()
            on_uart = await _read_frame(moxa_r2)
            self.assertEqual(dst_addr(on_uart), 501)
            moxa_w2.close()
            dte_w.close()
            await moxa_w2.wait_closed()
            await dte_w.wait_closed()
        finally:
            await mgr.stop()
            server.close()
            await server.wait_closed()

    async def test_outgoing_redials_when_incoming_returns(self) -> None:
        accepted: asyncio.Queue[tuple[asyncio.StreamReader, asyncio.StreamWriter]] = asyncio.Queue()

        async def on_dte(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
            await accepted.put((reader, writer))

        server = await asyncio.start_server(on_dte, "127.0.0.1", 0)
        dte_port = server.sockets[0].getsockname()[1]
        mgr = ConnectionManager(
            Config(
                bind="127.0.0.1",
                incoming_port=0,
                incoming_holdoff_s=0.05,
                dtes=[
                    DteListen(
                        name="dte-1",
                        port=dte_port,
                        source_id=1,
                        host="127.0.0.1",
                    )
                ],
            )
        )
        await mgr.start()
        try:
            _moxa_r, moxa_w = await asyncio.open_connection("127.0.0.1", mgr.bound_incoming)
            _dte_r1, dte_w1 = await asyncio.wait_for(accepted.get(), timeout=2.0)
            await self._wait_alive(mgr.dtes[1], "dte-1")
            moxa_w.close()
            await moxa_w.wait_closed()
            await asyncio.sleep(0.15)
            self.assertFalse(mgr.dtes[1].alive)
            moxa_r2, moxa_w2 = await asyncio.open_connection("127.0.0.1", mgr.bound_incoming)
            dte_r2, dte_w2 = await asyncio.wait_for(accepted.get(), timeout=2.0)
            await self._wait_alive(mgr.dtes[1], "dte-1")
            req = assemble_frame(src=1, dst=501, payload=b"\xbb")
            dte_w2.write(req)
            await dte_w2.drain()
            on_uart = await _read_frame(moxa_r2)
            self.assertEqual(src_addr(on_uart), 1)
            dte_w1.close()
            dte_w2.close()
            moxa_w2.close()
            await dte_w1.wait_closed()
            await dte_w2.wait_closed()
            await moxa_w2.wait_closed()
        finally:
            await mgr.stop()
            server.close()
            await server.wait_closed()

    async def test_parse_drop_logged_per_connection(self) -> None:
        host = "127.0.0.1"
        moxa_r, moxa_w = await asyncio.open_connection(host, self.mgr.bound_incoming)
        dte1_r, dte1_w = await asyncio.open_connection(host, self.mgr.bound_dtes[1])
        await self._wait_alive(self.mgr.incoming, "incoming")
        await self._wait_alive(self.mgr.dtes[1], "dte-1")
        bad_in = bytearray(assemble_frame(src=101, dst=1, payload=b"\x00"))
        bad_in[12] ^= 0xFF
        bad_hdr = bytearray(assemble_frame(src=1, dst=101, payload=b"\x00"))
        bad_hdr[12] ^= 0xFF
        good = assemble_frame(src=1, dst=501, payload=b"\xaa")
        try:
            with self.assertLogs("scomproxy.connection", level="WARNING") as captured:
                moxa_w.write(bytes(bad_in) + assemble_frame(src=101, dst=1, payload=b"\x01"))
                await moxa_w.drain()
                dte1_w.write(bytes(bad_hdr) + good)
                await dte1_w.drain()
                on_uart = await _read_frame(moxa_r)
                self.assertEqual(dst_addr(on_uart), 501)
                await asyncio.sleep(0.05)
            text = "\n".join(captured.output)
            self.assertIn("incoming drop header: header checksum", text)
            self.assertIn("dte-1 drop header: header checksum", text)
        finally:
            moxa_w.close()
            dte1_w.close()
            await moxa_w.wait_closed()
            await dte1_w.wait_closed()

    async def test_4k_payload_roundtrip(self) -> None:
        host = "127.0.0.1"
        moxa_r, moxa_w = await asyncio.open_connection(host, self.mgr.bound_incoming)
        dte1_r, dte1_w = await asyncio.open_connection(host, self.mgr.bound_dtes[1])
        await self._wait_alive(self.mgr.incoming, "incoming")
        await self._wait_alive(self.mgr.dtes[1], "dte-1")
        body = bytes((i * 13) & 0xFF for i in range(4096))
        try:
            req = assemble_frame(src=1, dst=101, payload=body)
            dte1_w.write(req)
            await dte1_w.drain()
            on_uart = await _read_frame(moxa_r)
            self.assertEqual(frame_payload(on_uart), body)
            reply = assemble_frame(src=101, dst=1, payload=body)
            moxa_w.write(reply)
            await moxa_w.drain()
            to_dte = await _read_frame(dte1_r)
            self.assertEqual(frame_payload(to_dte), body)
        finally:
            moxa_w.close()
            dte1_w.close()
            await moxa_w.wait_closed()
            await dte1_w.wait_closed()

    async def test_priority_cloud_drains_before_ha(self) -> None:
        host = "127.0.0.1"
        moxa_r, moxa_w = await asyncio.open_connection(host, self.mgr.bound_incoming)
        dte1_r, dte1_w = await asyncio.open_connection(host, self.mgr.bound_dtes[1])
        dte10_r, dte10_w = await asyncio.open_connection(host, self.mgr.bound_dtes[10])
        await self._wait_alive(self.mgr.incoming, "incoming")
        await self._wait_alive(self.mgr.dtes[1], "dte-1")
        await self._wait_alive(self.mgr.dtes[10], "dte-10")
        order: list[bytes] = []
        parser = ResidualParser()

        async def moxa() -> None:
            while len(order) < 11:
                data = await asyncio.wait_for(moxa_r.read(4096), timeout=3.0)
                if not data:
                    raise EOFError("moxa closed")
                for frame in parser.feed(data):
                    order.append(frame_payload(frame))
                    reply = assemble_frame(
                        src=dst_addr(frame),
                        dst=src_addr(frame),
                        payload=frame_payload(frame),
                    )
                    moxa_w.write(reply)
                    await moxa_w.drain()

        echo = asyncio.create_task(moxa())
        try:
            for i in range(8):
                dte10_w.write(assemble_frame(src=1, dst=101, payload=b"H" + bytes((i,))))
                await dte10_w.drain()
            for _ in range(50):
                if order:
                    break
                await asyncio.sleep(0.01)
            self.assertTrue(order, "HA frame did not reach UART")
            for i in range(3):
                dte1_w.write(assemble_frame(src=1, dst=101, payload=b"C" + bytes((i,))))
                await dte1_w.drain()
            await asyncio.wait_for(echo, timeout=5.0)
            cloud_at = [i for i, p in enumerate(order) if p.startswith(b"C")]
            self.assertEqual(len(cloud_at), 3)
            first, last = cloud_at[0], cloud_at[-1]
            self.assertEqual(order[first : last + 1], [b"C\x00", b"C\x01", b"C\x02"])
            self.assertTrue(all(p.startswith(b"H") for p in order[last + 1 :]))
        finally:
            echo.cancel()
            moxa_w.close()
            dte1_w.close()
            dte10_w.close()
            await moxa_w.wait_closed()
            await dte1_w.wait_closed()
            await dte10_w.wait_closed()

    async def test_same_level_takes_turns(self) -> None:
        mgr = ConnectionManager(
            Config(
                bind="127.0.0.1",
                incoming_port=0,
                dtes=[
                    DteListen(name="dte-1", port=0, source_id=1, src_override=None, priority=0),
                    DteListen(name="dte-10", port=0, source_id=10, src_override=10, priority=0),
                ],
            )
        )
        await mgr.start()
        host = "127.0.0.1"
        moxa_r, moxa_w = await asyncio.open_connection(host, mgr.bound_incoming)
        dte1_r, dte1_w = await asyncio.open_connection(host, mgr.bound_dtes[1])
        dte10_r, dte10_w = await asyncio.open_connection(host, mgr.bound_dtes[10])
        await self._wait_alive(mgr.incoming, "incoming")
        await self._wait_alive(mgr.dtes[1], "dte-1")
        await self._wait_alive(mgr.dtes[10], "dte-10")
        order: list[bytes] = []
        parser = ResidualParser()

        async def moxa() -> None:
            while len(order) < 6:
                data = await asyncio.wait_for(moxa_r.read(4096), timeout=3.0)
                if not data:
                    raise EOFError("moxa closed")
                for frame in parser.feed(data):
                    order.append(frame_payload(frame))
                    await asyncio.sleep(0.05)
                    reply = assemble_frame(
                        src=dst_addr(frame),
                        dst=src_addr(frame),
                        payload=frame_payload(frame),
                    )
                    moxa_w.write(reply)
                    await moxa_w.drain()

        echo = asyncio.create_task(moxa())
        try:
            for i in range(3):
                dte1_w.write(assemble_frame(src=1, dst=101, payload=b"A" + bytes((i,))))
                dte10_w.write(assemble_frame(src=1, dst=101, payload=b"B" + bytes((i,))))
                await dte1_w.drain()
                await dte10_w.drain()
            await asyncio.wait_for(echo, timeout=5.0)
            self.assertEqual(len(order), 6)
            tags = [p[:1] for p in order]
            self.assertEqual(tags.count(b"A"), 3)
            self.assertEqual(tags.count(b"B"), 3)
            self.assertNotEqual(tags, [b"A", b"A", b"A", b"B", b"B", b"B"])
            self.assertNotEqual(tags, [b"B", b"B", b"B", b"A", b"A", b"A"])
        finally:
            echo.cancel()
            moxa_w.close()
            dte1_w.close()
            dte10_w.close()
            await moxa_w.wait_closed()
            await dte1_w.wait_closed()
            await dte10_w.wait_closed()
            await mgr.stop()

    async def test_gapped_priority_levels(self) -> None:
        mgr = ConnectionManager(
            Config(
                bind="127.0.0.1",
                incoming_port=0,
                dtes=[
                    DteListen(name="dte-1", port=0, source_id=1, src_override=None, priority=5),
                    DteListen(name="dte-10", port=0, source_id=10, src_override=10, priority=9),
                ],
            )
        )
        await mgr.start()
        host = "127.0.0.1"
        moxa_r, moxa_w = await asyncio.open_connection(host, mgr.bound_incoming)
        dte1_r, dte1_w = await asyncio.open_connection(host, mgr.bound_dtes[1])
        dte10_r, dte10_w = await asyncio.open_connection(host, mgr.bound_dtes[10])
        await self._wait_alive(mgr.incoming, "incoming")
        await self._wait_alive(mgr.dtes[1], "dte-1")
        await self._wait_alive(mgr.dtes[10], "dte-10")
        order: list[bytes] = []
        parser = ResidualParser()

        async def moxa() -> None:
            while len(order) < 11:
                data = await asyncio.wait_for(moxa_r.read(4096), timeout=3.0)
                if not data:
                    raise EOFError("moxa closed")
                for frame in parser.feed(data):
                    order.append(frame_payload(frame))
                    reply = assemble_frame(
                        src=dst_addr(frame),
                        dst=src_addr(frame),
                        payload=frame_payload(frame),
                    )
                    moxa_w.write(reply)
                    await moxa_w.drain()

        echo = asyncio.create_task(moxa())
        try:
            for i in range(8):
                dte10_w.write(assemble_frame(src=1, dst=101, payload=b"H" + bytes((i,))))
                await dte10_w.drain()
            for _ in range(50):
                if order:
                    break
                await asyncio.sleep(0.01)
            self.assertTrue(order, "level 9 frame did not reach UART")
            for i in range(3):
                dte1_w.write(assemble_frame(src=1, dst=101, payload=b"C" + bytes((i,))))
                await dte1_w.drain()
            await asyncio.wait_for(echo, timeout=5.0)
            high_at = [i for i, p in enumerate(order) if p.startswith(b"C")]
            self.assertEqual(len(high_at), 3)
            first, last = high_at[0], high_at[-1]
            self.assertEqual(order[first : last + 1], [b"C\x00", b"C\x01", b"C\x02"])
            self.assertTrue(all(p.startswith(b"H") for p in order[last + 1 :]))
        finally:
            echo.cancel()
            moxa_w.close()
            dte1_w.close()
            dte10_w.close()
            await moxa_w.wait_closed()
            await dte1_w.wait_closed()
            await dte10_w.wait_closed()
            await mgr.stop()
