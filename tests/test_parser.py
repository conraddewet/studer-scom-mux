"""Residual parse: drop-1, header checksum before N, no jump-to-AA."""

import unittest

from scomproxy.frame import assemble_frame, checksum, dst_addr, set_dst, set_src, src_addr
from scomproxy.parser import ResidualParser


class ChecksumTests(unittest.TestCase):
    def test_roundtrip_empty_payload(self) -> None:
        frame = assemble_frame(src=1, dst=101, payload=b"")
        self.assertEqual(frame[0], 0xAA)
        self.assertEqual(len(frame), 16)
        p = ResidualParser()
        self.assertEqual(p.feed(frame), [frame])

    def test_payload_containing_aa(self) -> None:
        payload = bytes((0xAA, 0x00, 0xAA))
        frame = assemble_frame(src=1, dst=501, payload=payload)
        p = ResidualParser()
        self.assertEqual(p.feed(frame), [frame])


class ResidualTests(unittest.TestCase):
    def test_garbage_then_frame(self) -> None:
        frame = assemble_frame(src=1, dst=101, payload=b"\x01\x02")
        p = ResidualParser()
        self.assertEqual(p.feed(b"\x00\xff" + frame), [frame])

    def test_two_frames_in_one_chunk(self) -> None:
        a = assemble_frame(src=1, dst=101, payload=b"\x01")
        b = assemble_frame(src=1, dst=102, payload=b"\x02")
        p = ResidualParser()
        self.assertEqual(p.feed(a + b), [a, b])

    def test_split_across_feeds(self) -> None:
        frame = assemble_frame(src=10, dst=101, payload=b"hello")
        p = ResidualParser()
        self.assertEqual(p.feed(frame[:7]), [])
        self.assertEqual(p.feed(frame[7:]), [frame])

    def test_bad_header_checksum_drop1(self) -> None:
        frame = bytearray(assemble_frame(src=1, dst=101, payload=b"\x00"))
        good = assemble_frame(src=2, dst=103, payload=b"\x99")
        frame[12] ^= 0xFF
        p = ResidualParser()
        self.assertEqual(p.feed(bytes(frame) + good), [good])
        self.assertIn("header checksum", [d.reason for d in p.take_drops()])

    def test_payload_4k(self) -> None:
        payload = bytes((i * 17) & 0xFF for i in range(4096))
        frame = assemble_frame(src=1, dst=101, payload=payload)
        self.assertEqual(len(frame), 14 + 4096 + 2)
        p = ResidualParser()
        self.assertEqual(p.feed(frame[:20]), [])
        self.assertEqual(p.feed(frame[20:]), [frame])

    def test_payload_1034_live_ux_size(self) -> None:
        payload = b"\xaa" * 1034
        frame = assemble_frame(src=501, dst=1, payload=payload)
        p = ResidualParser()
        self.assertEqual(p.feed(frame), [frame])

    def test_bad_data_checksum_drop1(self) -> None:
        frame = bytearray(assemble_frame(src=1, dst=101, payload=b"\x11\x22"))
        good = assemble_frame(src=1, dst=101, payload=b"\x33")
        frame[-1] ^= 0x01
        p = ResidualParser()
        self.assertEqual(p.feed(bytes(frame) + good), [good])
        self.assertIn("data checksum", [d.reason for d in p.take_drops()])

    def test_incomplete_not_dropped(self) -> None:
        frame = assemble_frame(src=1, dst=101, payload=b"\x01\x02\x03")
        p = ResidualParser()
        self.assertEqual(p.feed(frame[:14]), [])
        self.assertEqual(len(p._buf), 14)
        self.assertEqual(p.feed(frame[14:]), [frame])

    def test_idle_drops_incomplete_header(self) -> None:
        p = ResidualParser(idle_s=10.0)
        t0 = 1000.0
        self.assertEqual(p.feed(b"\xaa\x00\x01", now=t0), [])
        self.assertEqual(p.feed(b"", now=t0 + 11.0), [])
        self.assertEqual(p._buf, bytearray())
        self.assertIn("idle incomplete header", [d.reason for d in p.take_drops()])

    def test_reset(self) -> None:
        p = ResidualParser()
        p.feed(b"\xaa\x00")
        p.reset()
        self.assertEqual(len(p._buf), 0)
        self.assertIsNone(p.last_rx)


class AddressPatchTests(unittest.TestCase):
    def test_set_src_keeps_payload_checksum(self) -> None:
        payload = b"\x01\x02\x03\x04"
        frame = assemble_frame(src=1, dst=101, payload=payload)
        patched = set_src(frame, 10)
        self.assertEqual(src_addr(patched), 10)
        self.assertEqual(dst_addr(patched), 101)
        self.assertEqual(patched[14:18], payload)
        self.assertEqual(patched[-2:], frame[-2:])
        p = ResidualParser()
        self.assertEqual(p.feed(patched), [patched])

    def test_set_dst(self) -> None:
        frame = assemble_frame(src=501, dst=10, payload=b"\xaa")
        patched = set_dst(frame, 1)
        self.assertEqual(dst_addr(patched), 1)
        self.assertEqual(src_addr(patched), 501)
        p = ResidualParser()
        self.assertEqual(p.feed(patched), [patched])


if __name__ == "__main__":
    unittest.main()
