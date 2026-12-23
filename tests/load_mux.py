"""PC harness for the test mux. Not run inside Docker.

Moxa mock: TCP client → 127.0.0.1:4010 (published incoming).
DTE servers: listen 0.0.0.0:4011 (src 1) and :4012 (src 10). Mux dials those.
"""

from __future__ import annotations

import asyncio
import os
import sys

from scomproxy.frame import assemble_frame, dst_addr, payload, src_addr
from scomproxy.parser import ResidualParser

N = int(os.environ.get("SCOMPROXY_LOAD_N", "1000"))
PAYLOAD_BYTES = int(os.environ.get("SCOMPROXY_PAYLOAD_BYTES", "0"))
HOST = os.environ.get("SCOMPROXY_TEST_HOST", "127.0.0.1")
BIND = os.environ.get("SCOMPROXY_DTE_BIND", "0.0.0.0")
INCOMING = int(os.environ.get("SCOMPROXY_INCOMING_PORT", "4010"))
DTE1 = int(os.environ.get("SCOMPROXY_DTE1_PORT", "4011"))
DTE2 = int(os.environ.get("SCOMPROXY_DTE2_PORT", "4012"))
FLAP_COUNT = int(os.environ.get("SCOMPROXY_MOXA_FLAP_COUNT", "0"))
FLAP_GAP_S = float(os.environ.get("SCOMPROXY_MOXA_FLAP_GAP_S", "2"))
XT = 101


def _body(tag: bytes, i: int, payload_bytes: int) -> bytes:
    head = tag + i.to_bytes(4, "little")
    if payload_bytes <= 0:
        return head
    if payload_bytes < len(head):
        raise ValueError(f"payload_bytes {payload_bytes} shorter than tag")
    pad = bytes((i + j) & 0xFF for j in range(payload_bytes - len(head)))
    return head + pad


async def _connect(host: str, port: int) -> tuple[asyncio.StreamReader, asyncio.StreamWriter]:
    last: Exception | None = None
    for _ in range(100):
        try:
            return await asyncio.open_connection(host, port)
        except OSError as exc:
            last = exc
            await asyncio.sleep(0.1)
    raise RuntimeError(f"could not connect {host}:{port}: {last}")


async def uart_echo(stop: asyncio.Event) -> None:
    reader, writer = await _connect(HOST, INCOMING)
    parser = ResidualParser()
    pending: list[bytes] = []
    try:
        while not stop.is_set():
            try:
                data = await asyncio.wait_for(reader.read(4096), timeout=0.2)
            except asyncio.TimeoutError:
                continue
            if not data:
                break
            pending.extend(parser.feed(data))
            while pending:
                req = pending.pop(0)
                reply = assemble_frame(
                    src=dst_addr(req),
                    dst=src_addr(req),
                    payload=payload(req),
                )
                writer.write(reply)
                await writer.drain()
    finally:
        writer.close()
        try:
            await writer.wait_closed()
        except Exception:
            pass


async def _dte_session(
    reader: asyncio.StreamReader,
    writer: asyncio.StreamWriter,
    tag: bytes,
    count: int,
    payload_bytes: int = 0,
) -> list[bytes]:
    parser = ResidualParser()
    got: list[bytes] = []
    extra: list[bytes] = []

    async def _recv() -> None:
        while len(got) < count:
            data = await asyncio.wait_for(reader.read(8192), timeout=60.0)
            if not data:
                raise EOFError(f"dte closed after {len(got)}/{count}")
            extra.extend(payload(frame) for frame in parser.feed(data))
            while extra and len(got) < count:
                got.append(extra.pop(0))

    recv_task = asyncio.create_task(_recv())
    try:
        for i in range(count):
            body = _body(tag, i, payload_bytes)
            writer.write(assemble_frame(src=1, dst=XT, payload=body))
            await writer.drain()
        await recv_task
    except Exception:
        recv_task.cancel()
        await asyncio.gather(recv_task, return_exceptions=True)
        raise
    if extra:
        raise RuntimeError(f"dte extra replies: {len(extra)}")
    return got


async def dte_server(port: int, tag: bytes, count: int, payload_bytes: int = 0) -> list[bytes]:
    server, accepted = await _listen_dte(port)
    try:
        reader, writer = await asyncio.wait_for(accepted.get(), timeout=30.0)
        try:
            return await _dte_session(reader, writer, tag, count, payload_bytes)
        finally:
            await _close_writer(writer)
    finally:
        server.close()
        await server.wait_closed()


async def _listen_dte(
    port: int,
) -> tuple[asyncio.AbstractServer, asyncio.Queue[tuple[asyncio.StreamReader, asyncio.StreamWriter]]]:
    accepted: asyncio.Queue[tuple[asyncio.StreamReader, asyncio.StreamWriter]] = asyncio.Queue()

    async def on_client(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        await accepted.put((reader, writer))

    server = await asyncio.start_server(on_client, BIND, port)
    return server, accepted


async def _close_writer(writer: asyncio.StreamWriter) -> None:
    writer.close()
    try:
        await writer.wait_closed()
    except Exception:
        pass


async def _close_pair(
    pair: tuple[tuple[asyncio.StreamReader, asyncio.StreamWriter], tuple[asyncio.StreamReader, asyncio.StreamWriter]],
) -> None:
    for _reader, writer in pair:
        await _close_writer(writer)


async def _drain_accepts(
    q: asyncio.Queue[tuple[asyncio.StreamReader, asyncio.StreamWriter]],
) -> None:
    while not q.empty():
        _reader, writer = q.get_nowait()
        await _close_writer(writer)


async def _wait_outgoing(
    q1: asyncio.Queue[tuple[asyncio.StreamReader, asyncio.StreamWriter]],
    q2: asyncio.Queue[tuple[asyncio.StreamReader, asyncio.StreamWriter]],
    label: str,
) -> tuple[tuple[asyncio.StreamReader, asyncio.StreamWriter], tuple[asyncio.StreamReader, asyncio.StreamWriter]]:
    first, second = await asyncio.wait_for(asyncio.gather(q1.get(), q2.get()), timeout=30.0)
    print(f"{label}: outgoing 4011 and 4012 accepted", flush=True)
    return first, second


def _check(a: list[bytes], b: list[bytes], payload_bytes: int = 0) -> int:
    expect_a = [_body(b"A", i, payload_bytes) for i in range(N)]
    expect_b = [_body(b"B", i, payload_bytes) for i in range(N)]
    if a != expect_a:
        print(f"DTE1 mismatch: got {len(a)} expected {N}", file=sys.stderr)
        if a and a != expect_a:
            print(f" first_len={len(a[0])} last_len={len(a[-1])}", file=sys.stderr)
        return 1
    if b != expect_b:
        print(f"DTE2 mismatch: got {len(b)} expected {N}", file=sys.stderr)
        return 1
    if any(p.startswith(b"B") for p in a) or any(p.startswith(b"A") for p in b):
        print("cross-talk", file=sys.stderr)
        return 1
    size = payload_bytes if payload_bytes > 0 else "small"
    print(
        f"ok: {N} each payload={size} incoming={HOST}:{INCOMING} dte-listen={DTE1},{DTE2} no cross-talk",
        flush=True,
    )
    return 0


async def run(payload_bytes: int = 0) -> int:
    stop = asyncio.Event()
    echo = asyncio.create_task(uart_echo(stop))
    try:
        a, b = await asyncio.gather(
            dte_server(DTE1, b"A", N, payload_bytes),
            dte_server(DTE2, b"B", N, payload_bytes),
        )
    finally:
        stop.set()
        echo.cancel()
        await asyncio.gather(echo, return_exceptions=True)
    return _check(a, b, payload_bytes)


async def _start_moxa() -> tuple[asyncio.Event, asyncio.Task[None]]:
    stop = asyncio.Event()
    return stop, asyncio.create_task(uart_echo(stop))


async def _stop_moxa(stop: asyncio.Event, task: asyncio.Task[None]) -> None:
    stop.set()
    task.cancel()
    await asyncio.gather(task, return_exceptions=True)


async def run_flap(count: int, gap_s: float, payload_bytes: int = 0) -> int:
    """Flap only the harness Moxa. Do not restart or rebuild the mux container."""
    srv1, q1 = await _listen_dte(DTE1)
    srv2, q2 = await _listen_dte(DTE2)
    echo_stop = asyncio.Event()
    echo: asyncio.Task[None] | None = None
    try:
        for i in range(1, count + 1):
            echo_stop, echo = await _start_moxa()
            print(f"moxa connect {i}/{count}", flush=True)
            pair = await _wait_outgoing(q1, q2, f"cycle {i}/{count}")
            await _stop_moxa(echo_stop, echo)
            echo = None
            print(f"moxa drop {i}/{count}; gap {gap_s:.0f}s", flush=True)
            await asyncio.sleep(gap_s)
            await _close_pair(pair)
            await _drain_accepts(q1)
            await _drain_accepts(q2)
        echo_stop, echo = await _start_moxa()
        print("moxa left connected", flush=True)
        final = await _wait_outgoing(q1, q2, "final")
        print("outgoing established on 4011 and 4012", flush=True)
        (r1, w1), (r2, w2) = final
        try:
            a, b = await asyncio.gather(
                _dte_session(r1, w1, b"A", N, payload_bytes),
                _dte_session(r2, w2, b"B", N, payload_bytes),
            )
        finally:
            await _close_pair(final)
        return _check(a, b, payload_bytes)
    finally:
        if echo is not None:
            await _stop_moxa(echo_stop, echo)
        srv1.close()
        srv2.close()
        await asyncio.gather(srv1.wait_closed(), srv2.wait_closed(), return_exceptions=True)


async def run_priority() -> int:
    """HA floods first. Cloud frames must drain before the remaining HA frames."""
    order: list[bytes] = []
    stop = asyncio.Event()

    async def moxa() -> None:
        reader, writer = await _connect(HOST, INCOMING)
        parser = ResidualParser()
        try:
            while not stop.is_set():
                try:
                    data = await asyncio.wait_for(reader.read(4096), timeout=0.2)
                except asyncio.TimeoutError:
                    continue
                if not data:
                    break
                for frame in parser.feed(data):
                    body = payload(frame)
                    order.append(body)
                    writer.write(
                        assemble_frame(
                            src=dst_addr(frame),
                            dst=src_addr(frame),
                            payload=body,
                        )
                    )
                    await writer.drain()
        finally:
            writer.close()
            try:
                await writer.wait_closed()
            except Exception:
                pass

    srv1, q1 = await _listen_dte(DTE1)
    srv2, q2 = await _listen_dte(DTE2)
    echo = asyncio.create_task(moxa())
    try:
        (r1, w1), (r2, w2) = await _wait_outgoing(q1, q2, "priority")
        ha_n = 40
        cloud_n = 5
        for i in range(ha_n):
            w2.write(assemble_frame(src=1, dst=XT, payload=b"H" + i.to_bytes(2, "little")))
            await w2.drain()
        for _ in range(100):
            if order:
                break
            await asyncio.sleep(0.01)
        if not order:
            print("HA frame did not reach UART", file=sys.stderr)
            return 1
        for i in range(cloud_n):
            w1.write(assemble_frame(src=1, dst=XT, payload=b"C" + i.to_bytes(2, "little")))
            await w1.drain()
        got_c = 0
        got_h = 0
        p1 = ResidualParser()
        p2 = ResidualParser()
        deadline = asyncio.get_running_loop().time() + 15.0
        while (got_c < cloud_n or got_h < ha_n) and asyncio.get_running_loop().time() < deadline:
            if got_c < cloud_n:
                try:
                    data = await asyncio.wait_for(r1.read(4096), timeout=0.2)
                except asyncio.TimeoutError:
                    data = b""
                if data:
                    got_c += len(p1.feed(data))
            if got_h < ha_n:
                try:
                    data = await asyncio.wait_for(r2.read(4096), timeout=0.2)
                except asyncio.TimeoutError:
                    data = b""
                if data:
                    got_h += len(p2.feed(data))
        cloud_at = [i for i, body in enumerate(order) if body.startswith(b"C")]
        if got_c != cloud_n or got_h != ha_n or len(cloud_at) != cloud_n:
            print(
                f"priority mismatch: uart={len(order)} cloud={got_c}/{cloud_n} ha={got_h}/{ha_n}",
                file=sys.stderr,
            )
            return 1
        first, last = cloud_at[0], cloud_at[-1]
        expect = [b"C" + i.to_bytes(2, "little") for i in range(cloud_n)]
        if order[first : last + 1] != expect:
            print(f"cloud frames not contiguous: {order[first:last+1]!r}", file=sys.stderr)
            return 1
        if any(body.startswith(b"C") for body in order[last + 1 :]):
            print("HA frame after cloud drain", file=sys.stderr)
            return 1
        print(
            f"ok: priority cloud drained {cloud_n} before remaining HA; uart={len(order)}",
            flush=True,
        )
        await _close_pair(((r1, w1), (r2, w2)))
        return 0
    finally:
        stop.set()
        echo.cancel()
        await asyncio.gather(echo, return_exceptions=True)
        srv1.close()
        srv2.close()
        await asyncio.gather(srv1.wait_closed(), srv2.wait_closed(), return_exceptions=True)


async def run_drop_log() -> int:
    """Send bad headers through the PC harness. Mux must log why, per connection."""
    import subprocess

    srv1, q1 = await _listen_dte(DTE1)
    srv2, q2 = await _listen_dte(DTE2)
    moxa_r, moxa_w = await _connect(HOST, INCOMING)
    try:
        (r1, w1), (r2, w2) = await _wait_outgoing(q1, q2, "drop-log")
        bad_hdr = bytearray(assemble_frame(src=1, dst=XT, payload=b"\x00"))
        bad_hdr[12] ^= 0xFF
        bad_data = bytearray(assemble_frame(src=1, dst=XT, payload=b"\x11"))
        bad_data[-1] ^= 0x01
        moxa_w.write(b"\x00\xff")
        await moxa_w.drain()
        w1.write(bytes(bad_hdr))
        await w1.drain()
        w2.write(bytes(bad_data))
        await w2.drain()
        await asyncio.sleep(0.4)
        logs = subprocess.check_output(
            ["docker", "logs", "scomproxy-test"],
            stderr=subprocess.STDOUT,
            text=True,
        )
        need = [
            "incoming drop header: not SOF",
            "dte-1 drop header: header checksum",
            "dte-10 drop header: data checksum",
        ]
        missing = [line for line in need if line not in logs]
        await _close_writer(moxa_w)
        await _close_pair(((r1, w1), (r2, w2)))
        if missing:
            print("missing log lines:", *missing, sep="\n  ", file=sys.stderr)
            return 1
        print("ok: drop logs per connection with reason", flush=True)
        return 0
    finally:
        srv1.close()
        srv2.close()
        await asyncio.gather(srv1.wait_closed(), srv2.wait_closed(), return_exceptions=True)


def main() -> None:
    count = FLAP_COUNT
    gap = FLAP_GAP_S
    drop_log = False
    priority = False
    payload_bytes = PAYLOAD_BYTES
    args = sys.argv[1:]
    i = 0
    while i < len(args):
        if args[i] == "--flap-count" and i + 1 < len(args):
            count = int(args[i + 1])
            i += 2
            continue
        if args[i] == "--flap-gap" and i + 1 < len(args):
            gap = float(args[i + 1])
            i += 2
            continue
        if args[i] == "--payload-bytes" and i + 1 < len(args):
            payload_bytes = int(args[i + 1])
            i += 2
            continue
        if args[i] == "--drop-log":
            drop_log = True
            i += 1
            continue
        if args[i] == "--priority":
            priority = True
            i += 1
            continue
        i += 1
    if drop_log:
        raise SystemExit(asyncio.run(run_drop_log()))
    if priority:
        raise SystemExit(asyncio.run(run_priority()))
    if count > 0:
        raise SystemExit(asyncio.run(run_flap(count, gap, payload_bytes)))
    raise SystemExit(asyncio.run(run(payload_bytes)))


if __name__ == "__main__":
    main()
