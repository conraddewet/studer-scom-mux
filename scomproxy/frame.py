"""SCOM wire helpers. Addresses are little-endian. Do not parse the payload."""

SOF = 0xAA
HEADER_LEN = 14  # SOF + 11 header bytes + 2 header checksum
MAX_N = 0xFFFF  # data_length is uint16; no extra mux cap


def checksum(data: bytes) -> bytes:
    a, b = 0xFF, 0x00
    for byte in data:
        a = (a + byte) & 0xFF
        b = (b + a) & 0xFF
    return bytes((a, b))


def assemble_frame(
    *,
    flags: int = 0,
    src: int = 1,
    dst: int = 101,
    payload: bytes = b"",
) -> bytes:
    n = len(payload)
    if n > MAX_N:
        raise ValueError(f"payload N={n} exceeds uint16")
    header_body = (
        bytes((flags,))
        + src.to_bytes(4, "little")
        + dst.to_bytes(4, "little")
        + n.to_bytes(2, "little")
    )
    return bytes((SOF,)) + header_body + checksum(header_body) + payload + checksum(payload)


def src_addr(frame: bytes) -> int:
    return int.from_bytes(frame[2:6], "little")


def dst_addr(frame: bytes) -> int:
    return int.from_bytes(frame[6:10], "little")


def payload(frame: bytes) -> bytes:
    n = int.from_bytes(frame[10:12], "little")
    return frame[14 : 14 + n]


def _recompute_header_checksum(frame: bytearray) -> None:
    frame[12:14] = checksum(bytes(frame[1:12]))


def set_src(frame: bytes, src: int) -> bytes:
    out = bytearray(frame)
    out[2:6] = src.to_bytes(4, "little")
    _recompute_header_checksum(out)
    return bytes(out)


def set_dst(frame: bytes, dst: int) -> bytes:
    out = bytearray(frame)
    out[6:10] = dst.to_bytes(4, "little")
    _recompute_header_checksum(out)
    return bytes(out)
