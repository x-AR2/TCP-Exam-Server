import asyncio
import os
import socket
import sys
import threading
import time
import unittest

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from examserver import protocol as p  # noqa: E402


class FrameDecoderTests(unittest.TestCase):
    def test_roundtrip(self):
        msg = {"type": "SAVE", "seq": 1, "qid": 2, "answer": "B"}
        self.assertEqual(p.FrameDecoder().feed(p.encode(msg)), [msg])

    def test_byte_by_byte(self):
        msgs = [{"type": "HEARTBEAT"}, {"type": "SAVE", "seq": 5, "qid": 0, "answer": "x" * 500}]
        data = b"".join(p.encode(m) for m in msgs)
        dec = p.FrameDecoder()
        got = []
        for i in range(len(data)):
            got += dec.feed(data[i:i + 1])
        self.assertEqual(got, msgs)

    def test_two_frames_in_one_chunk(self):
        a, b = {"type": "A"}, {"type": "B"}
        self.assertEqual(p.FrameDecoder().feed(p.encode(a) + p.encode(b)), [a, b])

    def test_unicode(self):
        msg = {"type": "SAVE", "answer": "café 中文"}
        self.assertEqual(p.FrameDecoder().feed(p.encode(msg)), [msg])

    def test_oversize_rejected_before_buffering(self):
        dec = p.FrameDecoder(max_len=100)
        with self.assertRaises(p.ProtocolError):
            dec.feed(p.HEADER.pack(101))

    def test_zero_length_rejected(self):
        with self.assertRaises(p.ProtocolError):
            p.FrameDecoder().feed(p.HEADER.pack(0))

    def test_bad_json_and_non_object(self):
        with self.assertRaises(p.ProtocolError):
            p.FrameDecoder().feed(p.HEADER.pack(3) + b"{{{")
        with self.assertRaises(p.ProtocolError):
            p.FrameDecoder().feed(p.HEADER.pack(2) + b"[]")


class BlockingSocketTests(unittest.TestCase):
    def test_partial_writes_are_reassembled(self):
        a, b = socket.socketpair()
        msg = {"type": "SAVE", "seq": 9, "qid": 1, "answer": "y" * 2000}
        data = p.encode(msg)

        def writer():
            for i in range(0, len(data), 7):      # 7-byte dribbles
                a.sendall(data[i:i + 7])
                time.sleep(0.0005)

        t = threading.Thread(target=writer)
        t.start()
        self.assertEqual(p.recv_frame(b, idle_timeout=2, frame_timeout=5), msg)
        t.join()
        a.close()
        b.close()

    def test_idle_timeout(self):
        a, b = socket.socketpair()
        with self.assertRaises(p.IdleTimeout):
            p.recv_frame(b, idle_timeout=0.1)
        a.close()
        b.close()

    def test_stalled_frame_times_out(self):
        a, b = socket.socketpair()
        a.sendall(p.HEADER.pack(50) + b"{")      # promises 50 bytes, sends 1, then stalls
        with self.assertRaises(p.FrameTimeout):
            p.recv_frame(b, idle_timeout=1, frame_timeout=0.2)
        a.close()
        b.close()

    def test_slow_trickle_cannot_reset_deadline(self):
        a, b = socket.socketpair()
        data = p.HEADER.pack(40) + b"x" * 5

        def trickle():
            try:
                a.sendall(data[:1])
                for _ in range(20):
                    time.sleep(0.05)
                    a.sendall(b"x")
            except OSError:
                pass

        t = threading.Thread(target=trickle)
        t.start()
        start = time.monotonic()
        with self.assertRaises(p.FrameTimeout):
            p.recv_frame(b, idle_timeout=1, frame_timeout=0.3)
        self.assertLess(time.monotonic() - start, 0.6)
        a.close()
        b.close()
        t.join()

    def test_closed_mid_frame(self):
        a, b = socket.socketpair()
        a.sendall(p.HEADER.pack(50) + b"{")
        a.close()
        with self.assertRaises(p.ConnectionClosed):
            p.recv_frame(b, idle_timeout=1, frame_timeout=1)
        b.close()

    def test_clean_close(self):
        a, b = socket.socketpair()
        a.close()
        with self.assertRaises(p.ConnectionClosed):
            p.recv_frame(b, idle_timeout=1)
        b.close()


class AsyncReadTests(unittest.TestCase):
    def test_async_read_with_dribbles(self):
        async def run():
            got = {}

            async def handler(reader, writer):
                got["msg"] = await p.read_frame(reader, idle_timeout=2, frame_timeout=5)
                writer.close()

            server = await asyncio.start_server(handler, "127.0.0.1", 0)
            port = server.sockets[0].getsockname()[1]
            reader, writer = await asyncio.open_connection("127.0.0.1", port)
            msg = {"type": "SAVE", "seq": 1, "qid": 1, "answer": "z" * 300}
            data = p.encode(msg)
            for i in range(0, len(data), 11):
                writer.write(data[i:i + 11])
                await writer.drain()
                await asyncio.sleep(0.001)
            await asyncio.sleep(0.1)
            writer.close()
            server.close()
            return got["msg"], msg

        got, msg = asyncio.run(run())
        self.assertEqual(got, msg)


if __name__ == "__main__":
    unittest.main()
